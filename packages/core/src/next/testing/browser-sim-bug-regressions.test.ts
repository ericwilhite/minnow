/**
 * Regression suite for bugs and optimization invariants discovered during 5-lane
 * real-browser simulation across Chromium, Firefox, and WebKit (OPFS + IndexedDB):
 *
 * 1. Wide-row external sort spill step-loan cleanup (`exec/sort.ts`).
 * 2. LiveRuntime non-PK UPDATE unchanged suppression and `PlanningError` DML silence (`live/runtime.ts`).
 * 3. SQL `ALTER TABLE ADD COLUMN ... DEFAULT` + `db.migrate()` schema backfill interop (`engine/schema.ts`).
 * 4. Whole-DB `db.compact()` WAL recycle (`write/engine.ts`).
 * 5. Owner failover mid-admin (`compact`/`reindex`/`migrate`) `SessionLostError("result")` (`owner/server.ts`).
 * 6. Optimization invariants: `IndexFetch` reuse across memtable + durable groups, nullable ASCII/UTF-8
 *    `decodeFlat`, and multi-frame `Result.column()` parity.
 */
import { describe, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { ReservedGrant } from "../exec/admission.js";
import { ArraySource, batchesOf, CollectSink, INT, TEXT } from "../exec/join-fixtures.js";
import { drive } from "../exec/pipeline.js";
import { SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { SpillService } from "../spill/contract.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  fromWireError,
  ownerErrorRegistry,
  SessionLostError,
  type WireError,
} from "../owner/errors.js";
import { openOwner } from "../owner/native-boot.js";
import { PROTOCOL_VERSION } from "../owner/protocol.js";
import { publicOwner } from "./public-owner.test.fixture.js";

async function waitFor(predicate: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!predicate()) {
    if (performance.now() > deadline) throw new Error("Timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("real-browser simulation bug and optimization regressions", () => {
  it("spills wide-row external sorts under 64 MiB cap without step-loan RangeError", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE wide_sort (id INTEGER PRIMARY KEY, k INTEGER, payload TEXT)");
      const pad = "x".repeat(12_000);
      for (let base = 0; base < 650; base += 50) {
        const rows = Array.from({ length: 50 }, (_, i) => {
          const id = base + i + 1;
          return {
            id,
            k: (id * 7919) % 650,
            payload: `${String(650 - id).padStart(4, "0")}-${pad}`,
          };
        });
        await db.insert("wide_sort", rows);
      }

      // Full external sort via cursor (no LIMIT so Top-N does not bypass SortOperator spill).
      const seenIds: number[] = [];
      for await (const frame of db.cursor(
        "SELECT id, length(payload) AS len FROM wide_sort ORDER BY payload DESC, id ASC",
        [],
        { frameRows: 64 },
      )) {
        for (const row of frame.rows()) {
          seenIds.push(row.id as number);
          expect(row.len).toBe(12_005);
        }
      }
      expect(seenIds.length).toBe(650);
      expect(seenIds[0]).toBe(1);
      expect(seenIds[649]).toBe(650);
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      await owner.close();
    }
  });

  it("never charges retained spill write buffers to ReservedGrant step-loan progress credit", async () => {
    const types = [INT, TEXT];
    const min = sortMinimumBytes(types);
    const progressBytes = 2 << 20;
    const governor = new Governor(32 << 20);
    const fixed = await governor.admit({
      label: "sort-fixed",
      minimumBytes: min + progressBytes,
      spillable: false,
    });
    const extra = await governor.admit({
      label: "sort-extra",
      minimumBytes: 0,
      spillable: true,
    });
    const progress = new StepLoans(fixed, progressBytes, "query#1/sort#1/progress");
    // Bounded extra (= 0) forces SortOperator onto `#rowStep` progress loans when spilling wide rows,
    // matching real-browser OPFS/IDB `ScratchSpill` under tight 64 MiB multi-query pressure.
    const grant = new ReservedGrant(fixed, extra, min, progress, true);
    const baseSpill = new MemorySpillService();
    let allocatedDuringLoan = 0;
    let refusedDuringLoan = 0;
    const spill: SpillService = {
      get bytesInUse() {
        return baseSpill.bytesInUse;
      },
      sweep: () => baseSpill.sweep(),
      async create(id, budget) {
        const file = await baseSpill.create(id);
        let retained = 0;
        const wasLoaned = grant.loaned > 0;
        for (const candidate of [256 * 1024, 64 * 1024, 16 * 1024]) {
          if (budget.allocate(candidate)) {
            retained = candidate;
            if (wasLoaned) allocatedDuringLoan++;
            break;
          }
        }
        if (wasLoaned && retained === 0) refusedDuringLoan++;
        const origClose = file.close.bind(file);
        file.close = async () => {
          if (retained > 0) {
            const bytes = retained;
            retained = 0;
            budget.free(bytes);
          }
          await origClose();
        };
        return file;
      },
    };

    const pad = "w".repeat(12_000);
    const inputRows = Array.from({ length: 900 }, (_, i) => [
      i + 1,
      `${String(900 - i).padStart(4, "0")}-${pad}`,
    ]);
    const sink = new CollectSink();
    const sort = new SortOperator(
      {
        types,
        keys: [{ column: 1, direction: "asc", nulls: "last", collation: null }],
        limit: null,
        withTies: false,
        offset: 0,
      },
      { grant, spill, queryId: 1 },
      sink,
    );
    // Occupy remaining ordinary fixed credit after SortOperator initializes its base buffers
    // (simulating concurrent sibling/retained state under a tight 64 MiB cap) so the first row
    // enters `#makeRoom` -> `#rowStep` progress loan while spilling to a buffered SpillFile.
    const pinnedOrdinary = min - grant.allocated;
    if (pinnedOrdinary > 0) expect(grant.allocate(pinnedOrdinary)).toBe(true);
    try {
      await drive(
        new ArraySource(batchesOf(types, inputRows.slice(0, 60), { batchRows: 16 })),
        sort,
      );
      if (pinnedOrdinary > 0) grant.free(pinnedOrdinary);
      await sort.closed;
      expect(sink.aborted).toBeUndefined();
      expect(allocatedDuringLoan).toBe(0);
      expect(refusedDuringLoan).toBeGreaterThan(0);
      expect(sink.rows.length).toBe(60);
      expect(sink.rows[0]?.[0]).toBe(60);
      expect(sink.rows[59]?.[0]).toBe(1);
    } finally {
      await sort.closed.catch(() => undefined);
      progress.close();
      extra.close();
      fixed.close();
    }
    expect(governor.usedBytes).toBe(0);
  });

  it("silences PlanningError on unrelated DML and ignores unrelated-table writes", async () => {
    const owner = await openOwner({ backend: new MemoryBackend() });
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, {
      ready: Promise.resolve(),
      status: () => "ready",
      close: async () => {
        await owner.close();
        channel.port1.close();
        channel.port2.close();
      },
    });
    const runtime = owner.engine.live;
    if (runtime === undefined) throw new Error("Live runtime missing");

    let q1Deliveries = 0;
    let q2Deliveries = 0;
    let q3Deliveries = 0;
    let q3Errors = 0;

    let h1: ReturnType<typeof runtime.subscribe> | null = null;
    let h2: ReturnType<typeof runtime.subscribe> | null = null;
    let h3: ReturnType<typeof runtime.subscribe> | null = null;
    try {
      await db.execute(
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, status TEXT NOT NULL)",
      );
      await db.execute("CREATE TABLE other_table (id INTEGER PRIMARY KEY, note TEXT NOT NULL)");
      await db.insert("tasks", [
        { id: 1, bucket: 1, status: "open" },
        { id: 2, bucket: 2, status: "open" },
      ]);
      await db.insert("other_table", [{ id: 1, note: "hello" }]);
      h1 = runtime.subscribe(
        "SELECT id, status FROM tasks WHERE bucket = 1 ORDER BY id",
        [],
        (delivery) => {
          q1Deliveries++;
          queueMicrotask(() => h1?.ack(delivery.version));
        },
        () => undefined,
        () => undefined,
      );
      h2 = runtime.subscribe(
        "SELECT id, note FROM other_table ORDER BY id",
        [],
        (delivery) => {
          q2Deliveries++;
          queueMicrotask(() => h2?.ack(delivery.version));
        },
        () => undefined,
        () => undefined,
      );
      h3 = runtime.subscribe(
        "SELECT missing_col FROM tasks ORDER BY id",
        [],
        (delivery) => {
          q3Deliveries++;
          queueMicrotask(() => h3?.ack(delivery.version));
        },
        (_error, version) => {
          q3Errors++;
          queueMicrotask(() => h3?.ack(version));
        },
        () => undefined,
      );

      await waitFor(
        () => runtime.stats.running === 0 && q1Deliveries > 0 && q2Deliveries > 0 && q3Errors === 1,
      );
      const q2Initial = q2Deliveries;
      const q1Initial = q1Deliveries;

      // 5 updates touching only `tasks` must NOT deliver to `other_table` and must NOT re-emit
      // PlanningError on h3.
      for (let i = 1; i <= 5; i++) {
        const before = q1Deliveries;
        await db.execute("UPDATE tasks SET status = $1 WHERE id = 1", [`step-${String(i)}`]);
        await waitFor(() => runtime.stats.running === 0 && q1Deliveries > before);
      }
      expect(q1Deliveries).toBe(q1Initial + 5);
      expect(q2Deliveries).toBe(q2Initial);
      expect(q3Errors).toBe(1);

      // Update on `other_table` MUST deliver to h2 and still not re-emit PlanningError on h3.
      await db.execute("UPDATE other_table SET note = 'updated' WHERE id = 1");
      await waitFor(() => runtime.stats.running === 0 && q2Deliveries > q2Initial);
      expect(q2Deliveries).toBe(q2Initial + 1);
      expect(q3Errors).toBe(1);

      // Catalog DDL adding missing_col MUST wake h3 and clear its PlanningError state.
      await db.execute("ALTER TABLE tasks ADD COLUMN missing_col INTEGER DEFAULT 7");
      await waitFor(() => runtime.stats.running === 0 && q3Deliveries > 0);
      expect(q3Deliveries).toBe(1);
    } finally {
      h1?.close();
      h2?.close();
      h3?.close();
      await db.close();
    }
  });

  it("allows db.migrate() after SQL ALTER TABLE ADD COLUMN ... DEFAULT on nullable column", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE orders (id INTEGER PRIMARY KEY, amount INTEGER)");
      await db.insert("orders", [
        { id: 1, amount: 10 },
        { id: 2, amount: 20 },
      ]);
      await db.execute("ALTER TABLE orders ADD COLUMN tag TEXT DEFAULT 'v1'");
      expect((await db.query("SELECT id, tag FROM orders ORDER BY id")).rows()).toEqual([
        { id: 1, tag: "v1" },
        { id: 2, tag: "v1" },
      ]);

      // Matching nullable column with .default("v1") succeeds without backfill Catch-22.
      const matching = schema([
        table(
          "orders",
          {
            id: column.integer(),
            amount: column.integer().nullable(),
            tag: column.string().nullable().default("v1"),
          },
          { primaryKey: ["id"] },
        ),
      ]);
      await db.migrate(matching);
      expect((await db.query("SELECT id, tag FROM orders ORDER BY id")).rows()).toEqual([
        { id: 1, tag: "v1" },
        { id: 2, tag: "v1" },
      ]);

      // Law (the schema guide, "Backfilling a new non-null column"): the value that ADD COLUMN
      // gave the existing rows is not a backfill, so any `.default(...)` or none is accepted. It
      // changes later rows only: the rows that were there keep 'v1'.
      const mismatched = schema([
        table(
          "orders",
          {
            id: column.integer(),
            amount: column.integer().nullable(),
            tag: column.string().nullable().default("v2"),
          },
          { primaryKey: ["id"] },
        ),
      ]);
      await db.migrate(mismatched);
      await db.execute("INSERT INTO orders (id, amount) VALUES (3, 30)");

      const stripped = schema([
        table(
          "orders",
          {
            id: column.integer(),
            amount: column.integer().nullable(),
            tag: column.string().nullable(),
          },
          { primaryKey: ["id"] },
        ),
      ]);
      await db.migrate(stripped);
      await db.execute("INSERT INTO orders (id, amount) VALUES (4, 40)");
      expect((await db.query("SELECT id, tag FROM orders ORDER BY id")).rows()).toEqual([
        { id: 1, tag: "v1" },
        { id: 2, tag: "v1" },
        { id: 3, tag: "v2" },
        { id: 4, tag: null },
      ]);
    } finally {
      await owner.close();
    }
  });

  it("recycles obsolete WAL during whole-DB db.compact() and keeps idle calls no-op", async () => {
    const owner = await publicOwner({ memtableRows: 128, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE keep (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE ephemeral (id INTEGER PRIMARY KEY, body TEXT)");
      await db.insert(
        "keep",
        Array.from({ length: 40 }, (_, i) => ({ id: i + 1, body: `keep-${String(i)}` })),
      );
      await db.insert(
        "ephemeral",
        Array.from({ length: 300 }, (_, i) => ({
          id: i + 1,
          body: `temp-${String(i)}-${"z".repeat(256)}`,
        })),
      );
      await db.execute("DROP TABLE ephemeral");
      expect(owner.core.harness.path.stats().logBytes).toBeGreaterThan(0);

      const r1 = await db.compact();
      expect(owner.core.harness.path.stats().logBytes).toBe(0);

      const r2 = await db.compact();
      expect(r2.groupsRewritten).toBe(0);
      expect(r2.groupsDropped).toBe(0);
      expect(r2.bytesAfter).toBeLessThanOrEqual(r1.bytesAfter);
      expect(owner.core.harness.path.stats().logBytes).toBe(0);
      expect((await db.query("SELECT count(*) AS c FROM keep")).rows()).toEqual([{ c: 40 }]);
      expect((await db.checkIntegrity()).ok).toBe(true);
    } finally {
      await owner.close();
    }
  });

  it("reports SessionLostError('result') rather than transaction/ROLLBACK for retried admin requests", async () => {
    const owner = await openOwner({ backend: new MemoryBackend() });
    const channel = new MessageChannel();
    owner.accept(channel.port2);
    const messages: Array<Record<string, unknown>> = [];
    const waiters: Array<(msg: Record<string, unknown>) => void> = [];
    channel.port1.onmessage = (event) => {
      const msg = event.data as Record<string, unknown>;
      if (msg.t === "alive" || msg.t === "diagnostic") return;
      const waiter = waiters.shift();
      if (waiter !== undefined) waiter(msg);
      else messages.push(msg);
    };
    const nextMessage = (): Promise<Record<string, unknown>> => {
      const queued = messages.shift();
      if (queued !== undefined) return Promise.resolve(queued);
      return new Promise((resolve) => waiters.push(resolve));
    };
    channel.port1.start();
    try {
      channel.port1.postMessage({
        t: "hello",
        databaseId: null,
        protocol: PROTOCOL_VERSION,
        minProtocol: PROTOCOL_VERSION,
        maxProtocol: PROTOCOL_VERSION,
        capabilities: [],
        build: "test",
        clientId: "00112233445566778899aabbccddeeff",
        livenessLock: "minnow-test-lock",
        previousOwnerId: null,
        generation: 1,
      });
      const welcome = await nextMessage();
      expect(welcome.t).toBe("welcome");

      // Send a retried non-resendable admin request (as after failover to a new owner).
      channel.port1.postMessage({
        t: "admin",
        seq: 1,
        sentAtMs: Date.now(),
        resolvedThrough: 0,
        live: true,
        resendable: false,
        retry: true,
        generation: 1,
        op: "compact",
        args: [{}],
      });
      const reply = await nextMessage();
      expect(reply.t).toBe("error");
      const err = fromWireError(reply.error as WireError, ownerErrorRegistry);
      expect(err).toBeInstanceOf(SessionLostError);
      expect((err as SessionLostError).code).toBe("MINNOW_SESSION_LOST");
      expect((err as SessionLostError).lost).toBe("result");
      expect(err.message).not.toMatch(/ROLLBACK/);
    } finally {
      channel.port1.close();
      channel.port2.close();
      await owner.close();
    }
  });

  it("preserves exact parity across IndexFetch reuse, nullable UTF-8 decodeFlat, and multi-frame Result.column()", async () => {
    const owner = await publicOwner({ memtableRows: 128, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, bucket INTEGER NOT NULL, note TEXT, flag BOOLEAN)",
      );
      await db.execute("CREATE INDEX idx_items_bucket ON items (bucket)");

      // Mix durable groups (flushed via memtableRows=128) and live memtable rows, plus deletes and NULLs.
      const total = 420;
      for (let base = 0; base < total; base += 60) {
        const rows = Array.from({ length: 60 }, (_, i) => {
          const id = base + i + 1;
          const note =
            id % 5 === 0
              ? null
              : id % 7 === 0
                ? `café-🚀-${String(id)}`
                : `plain-ascii-${String(id)}`;
          return { id, bucket: id % 10, note, flag: id % 2 === 0 };
        });
        await db.insert("items", rows);
      }
      await db.execute("DELETE FROM items WHERE id % 11 = 0");
      await db.execute("UPDATE items SET note = 'updated-ascii' WHERE id IN (3, 13, 303)");

      // Secondary IndexRange fetch spans multiple durable groups + unflushed memtable in
      // non-monotonic row order (e.g., high row in group 1 followed by low row in group 2).
      await db.execute("CREATE INDEX idx_items_bucket_id ON items (bucket, id DESC)");
      const indexed = await db.query(
        "SELECT id, bucket, note, flag FROM items WHERE bucket BETWEEN 2 AND 4 ORDER BY id",
      );
      const scanned = await db.query(
        "SELECT id, bucket, note, flag FROM items WHERE bucket + 0 BETWEEN 2 AND 4 ORDER BY id",
      );
      expect(indexed.rows()).toEqual(scanned.rows());
      expect(indexed.rowCount).toBeGreaterThan(100);
      const reverseIndexed = await db.query(
        "SELECT id, bucket, note, flag FROM items WHERE bucket = 3 ORDER BY id DESC",
      );
      const reverseScanned = await db.query(
        "SELECT id, bucket, note, flag FROM items WHERE bucket + 0 = 3 ORDER BY id DESC",
      );
      expect(reverseIndexed.rows()).toEqual(reverseScanned.rows());
      expect(reverseIndexed.rowCount).toBeGreaterThan(30);

      // Multi-frame Result.values() and Result.column() parity across nullable ASCII + multi-byte UTF-8 + booleans.
      const multi = await db.query(
        "SELECT id, note, flag, repeat(coalesce(note, 'x'), 256) AS pad FROM items ORDER BY id",
      );
      const rows = multi.rows();
      expect(multi.values(0)).toEqual(rows.map((r) => r.id));
      expect(multi.values(1)).toEqual(rows.map((r) => r.note));
      expect(multi.values(2)).toEqual(rows.map((r) => r.flag));
      const idCol = multi.column(0);
      const noteCol = multi.column(1);
      const flagCol = multi.column(2);
      expect(idCol.kind === "int32" && Array.from(idCol.values)).toEqual(rows.map((r) => r.id));
      expect(
        noteCol.kind === "text" && noteCol.encoding === "plain" && noteCol.offsets.length,
      ).toBe(rows.length + 1);
      expect(flagCol.kind === "bool" && Array.from(flagCol.values, (v) => v !== 0)).toEqual(
        rows.map((r) => r.flag),
      );
    } finally {
      await owner.close();
    }
  });
});
