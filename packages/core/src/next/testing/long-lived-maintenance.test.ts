/**
 * Long-lived database maintenance & compaction verification:
 * 1. Automatic dead row-group reclamation (`liveRowCount === 0`) on flush.
 * 2. Live table planning statistics refresh (`min`, `max`, `nullCount`) when groups drop/compact.
 * 3. Automatic background row-group compaction under multi-cycle rolling-window churn (PK, unique,
 *    secondary, FK indexes, shadow-model equivalence, reopen durability).
 * 4. OPFS/FileStore physical file shrinking via verbatim tail-extent relocation & `db.compact()`
 *    (including catalog blob relocation after `DROP TABLE`).
 * 5. FTS table safety during `db.compact()` (dead-group drops + verbatim tail relocation preserve
 *    FTS postings and `MATCH`/`BM25` queries across reopen).
 * 6. MVCC snapshot/cursor isolation while `db.compact()` rewrites & relocates groups concurrently.
 * 7. Public `MinnowDatabase` / `MinnowDatabaseClient` `compact()` API contract (table scoping,
 *    missing table refusal, `AbortSignal`, idempotent clean compact, non-resendability).
 */
import { afterAll, describe, expect, it } from "vitest";
import {
  generateInteractionPlan,
  runInteractionPlan,
  type SimulatedConnection,
} from "../../testing/interaction-simulator.js";
import { createReach, INTERACTION_COMPACT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabase } from "../owner/database.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { isResendable } from "../owner/sequence.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { ftsDef } from "../access/fts-def.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { positionalToNumbered } from "../../testing/oracle.js";

async function waitFor(predicate: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!predicate()) {
    if (performance.now() > deadline)
      throw new Error("Timed out waiting for maintenance condition");
    await new Promise((resolve) => setTimeout(resolve, 15));
  }
}

describe("long-lived database maintenance and db.compact()", () => {
  it("automatically drops 100%-deleted row groups on flush and clears table statistics", async () => {
    const owner = await publicOwner({
      memtableRows: 128,
      capBytes: 64 << 20,
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE events (id INTEGER PRIMARY KEY, ts INTEGER, note TEXT)");
      await db.execute("CREATE INDEX idx_events_ts ON events (ts)");

      // Insert 512 rows across 4 durable row groups (memtableRows = 128).
      for (let g = 0; g < 4; g++) {
        const rows = Array.from({ length: 128 }, (_, i) => {
          const id = g * 128 + i + 1;
          return { id, ts: id * 10, note: id % 2 === 0 ? null : `row-${String(id)}` };
        });
        await db.insert("events", rows);
      }
      await owner.core.harness.path.recycleLog();

      const tableDef = owner.core.harness.path.catalog.tableByName("events");
      if (tableDef === undefined) throw new Error("Expected events table");
      const tableId = tableDef.id;
      const beforeStats = owner.core.harness.path.statistics(tableId);
      expect(beforeStats?.rowCount).toBe(512);
      expect(beforeStats?.column(1)?.min).toBe(1);
      expect(beforeStats?.column(1)?.max).toBe(512);

      // Delete 100% of the first two groups (ids 1..256) and flush.
      await db.execute("DELETE FROM events WHERE id <= 256");
      await owner.core.harness.path.recycleLog();

      expect(owner.core.harness.path.maintenance.groupsDropped).toBeGreaterThanOrEqual(2);
      const midStats = owner.core.harness.path.statistics(tableId);
      expect(midStats?.rowCount).toBe(256);
      expect(midStats?.column(1)?.min).toBe(257);
      expect(midStats?.column(1)?.max).toBe(512);
      expect(midStats?.column(3)?.nullCount).toBe(128);

      // Delete all remaining rows and flush -> all groups dropped and statistics cleared.
      await db.execute("DELETE FROM events");
      await owner.core.harness.path.recycleLog();

      expect(owner.core.harness.path.maintenance.groupsDropped).toBeGreaterThanOrEqual(4);
      const emptyStats = owner.core.harness.path.statistics(tableId);
      expect(emptyStats?.rowCount).toBe(0);
      for (const col of tableDef.columns) {
        const colStats = emptyStats?.column(col.id);
        expect(colStats?.min).toBeNull();
        expect(colStats?.max).toBeNull();
        expect(colStats?.nullCount).toBe(0);
      }

      const integrity = await db.checkIntegrity();
      expect(integrity.ok).toBe(true);
      await owner.core.harness.space.audit();

      // Reopen on the same store and verify empty state + clean statistics survive.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        memtableRows: 128,
        capBytes: 64 << 20,
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        expect((await db2.query("SELECT count(*) AS c FROM events")).rows()).toEqual([{ c: 0 }]);
        expect((await db2.checkIntegrity()).ok).toBe(true);
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  });

  it("refreshes live table planning statistics after partial deletes and compaction", async () => {
    const owner = await publicOwner({
      memtableRows: 256,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE metrics (id INTEGER PRIMARY KEY, score INTEGER, tag TEXT)");
      const initial = Array.from({ length: 600 }, (_, i) => ({
        id: i + 1,
        score: i + 1,
        tag: i < 500 ? null : `live-${String(i + 1)}`,
      }));
      await db.insert("metrics", initial);
      await owner.core.harness.path.recycleLog();

      // Delete rows 1..500 (including all 500 NULL tags) and insert rows 1001..1100.
      await db.execute("DELETE FROM metrics WHERE id <= 500");
      await db.insert(
        "metrics",
        Array.from({ length: 100 }, (_, i) => ({
          id: 1001 + i,
          score: 1001 + i,
          tag: `new-${String(1001 + i)}`,
        })),
      );

      const report = await db.compact({ tableName: "metrics" });
      expect(report.groupsRewritten + report.groupsDropped).toBeGreaterThan(0);
      expect(report.statisticsRefreshed).toBeGreaterThan(0);

      const metricsDef = owner.core.harness.path.catalog.tableByName("metrics");
      if (metricsDef === undefined) throw new Error("Expected metrics table");
      const stats = owner.core.harness.path.statistics(metricsDef.id);
      if (stats === null) throw new Error("Expected metrics statistics");
      expect(stats.rowCount).toBe(200);
      const scoreCol = stats.column(2);
      const tagCol = stats.column(3);
      expect(scoreCol?.min).toBe(501);
      expect(scoreCol?.max).toBe(1100);
      expect(tagCol?.nullCount).toBe(0);

      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("automatically compacts sparse groups during multi-cycle rolling-window churn and preserves all indexes", async () => {
    const owner = await publicOwner({
      memtableRows: 256,
      capBytes: 64 << 20,
      tuning: {
        merges: { mode: "auto" },
        compaction: {
          mode: "auto",
          minDeadRatio: 0.5,
          minSparseGroupRows: 128,
        },
      },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE parents (pid INTEGER PRIMARY KEY, label TEXT UNIQUE)");
      await db.execute(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parents(pid), code TEXT UNIQUE, val INTEGER, payload TEXT)",
      );
      await db.execute("CREATE INDEX idx_items_val ON items (val)");

      await db.insert(
        "parents",
        Array.from({ length: 10 }, (_, i) => ({ pid: i + 1, label: `p-${String(i + 1)}` })),
      );

      // Shadow model tracking live rows across 14 rolling-window cycles.
      const shadow = new Map<number, { pid: number; code: string; val: number; payload: string }>();
      let nextId = 1;

      for (let cycle = 0; cycle < 14; cycle++) {
        const batch: Array<{
          id: number;
          pid: number;
          code: string;
          val: number;
          payload: string;
        }> = [];
        for (let i = 0; i < 260; i++) {
          const id = nextId++;
          const row = {
            pid: (id % 10) + 1,
            code: `code-${String(id)}`,
            val: (id * 37) % 1000,
            payload: `cycle-${String(cycle)}-payload-${String(id).padStart(6, "0")}`,
          };
          shadow.set(id, row);
          batch.push({ id, ...row });
        }
        await db.insert("items", batch);

        // Delete ~75% of rows from two cycles ago, leaving sparse groups (25% live) that trigger
        // automatic background compaction, plus update a slice of remaining rows.
        const deleteCutoff = nextId - 520;
        if (deleteCutoff > 0) {
          await db.execute("DELETE FROM items WHERE id <= $1 AND id % 4 <> 0", [deleteCutoff]);
          for (const id of [...shadow.keys()]) {
            if (id <= deleteCutoff && id % 4 !== 0) shadow.delete(id);
          }
          await db.execute(
            "UPDATE items SET val = val + 1 WHERE id > $1 AND id <= $2 AND id % 5 = 0",
            [Math.max(0, deleteCutoff - 260), deleteCutoff],
          );
          for (const [id, row] of shadow) {
            if (id > Math.max(0, deleteCutoff - 260) && id <= deleteCutoff && id % 5 === 0) {
              row.val += 1;
            }
          }
        }
      }

      // Let background compaction settle on its own without calling db.compact().
      await owner.core.harness.path.recycleLog();
      await waitFor(() => owner.core.harness.path.maintenance.compactions > 0, 5000);

      // Verify exact agreement with shadow model via PK, unique, secondary index, and full scan.
      const rows = (
        await db.query<{ id: number; pid: number; code: string; val: number; payload: string }>(
          "SELECT id, pid, code, val, payload FROM items ORDER BY id",
        )
      ).rows();
      expect(rows.length).toBe(shadow.size);
      for (const row of rows) {
        const expected = shadow.get(row.id);
        if (expected === undefined) throw new Error(`Unexpected row ${String(row.id)}`);
        expect(row).toEqual({ id: row.id, ...expected });
      }

      // Spot-check indexed lookups (PK, UNIQUE, secondary).
      const sampleIds = [...shadow.keys()].filter((_, idx) => idx % 40 === 0);
      for (const id of sampleIds) {
        const expected = shadow.get(id);
        if (expected === undefined) throw new Error(`Missing shadow row ${String(id)}`);
        expect((await db.query("SELECT code FROM items WHERE id = $1", [id])).rows()).toEqual([
          { code: expected.code },
        ]);
        expect(
          (await db.query("SELECT id FROM items WHERE code = $1", [expected.code])).rows(),
        ).toEqual([{ id }]);
        const byVal = (
          await db.query<{ id: number }>("SELECT id FROM items WHERE val = $1", [expected.val])
        ).rows();
        expect(byVal.some((r) => r.id === id)).toBe(true);
      }

      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();

      // Reopen and verify full durability after background compaction.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        memtableRows: 256,
        capBytes: 64 << 20,
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        expect((await db2.query("SELECT count(*) AS c FROM items")).rows()).toEqual([
          { c: shadow.size },
        ]);
        expect((await db2.checkIntegrity()).ok).toBe(true);
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  });

  it("physically shrinks backing file size via OPFS tail-extent relocation on db.compact()", async () => {
    const owner = await publicOwner({
      memtableRows: 512,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE big_table (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE cold_tail (id INTEGER PRIMARY KEY, k TEXT, v INTEGER)");
      await db.execute("CREATE INDEX idx_cold_k ON cold_tail (k)");

      // Write ~2 MiB of high-entropy data into big_table so data file grows past 2 MiB.
      const chunk = (seed: number): string => {
        let s = "";
        let x = seed | 1;
        for (let i = 0; i < 600; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };
      for (let b = 0; b < 6; b++) {
        await db.insert(
          "big_table",
          Array.from({ length: 512 }, (_, i) => {
            const id = b * 512 + i + 1;
            return { id, body: chunk(id) };
          }),
        );
      }
      await owner.core.harness.path.recycleLog();

      // Write a small cold table at the high-water mark (tail of the file).
      await db.insert(
        "cold_tail",
        Array.from({ length: 25 }, (_, i) => ({
          id: i + 1,
          k: `cold-key-${String(i + 1)}`,
          v: (i + 1) * 100,
        })),
      );
      await owner.core.harness.path.recycleLog();

      // Drop big_table, leaving a massive free hole behind cold_tail + catalog at the tail.
      await db.execute("DROP TABLE big_table");

      const beforeDataBytes = owner.core.harness.space.stats.dataBytes;
      expect(beforeDataBytes).toBeGreaterThan(1_000_000);

      // Compact: relocates cold_tail (group, index runs, directory, stats) + catalog into low holes
      // and truncates the physical data file.
      const report = await db.compact();
      const afterDataBytes = owner.core.harness.space.stats.dataBytes;

      expect(report.bytesBefore).toBe(beforeDataBytes);
      expect(report.bytesAfter).toBe(afterDataBytes);
      expect(report.groupsRelocated).toBeGreaterThanOrEqual(1);
      expect(afterDataBytes).toBeLessThan(beforeDataBytes * 0.25);

      // Verify cold_tail data and secondary index survived relocation intact.
      expect((await db.query("SELECT count(*) AS c FROM cold_tail")).rows()).toEqual([{ c: 25 }]);
      expect(
        (await db.query("SELECT id, v FROM cold_tail WHERE k = 'cold-key-17'")).rows(),
      ).toEqual([{ id: 17, v: 1700 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();

      // Reopen on the shrunken file and confirm everything survives cleanly.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        memtableRows: 512,
        capBytes: 64 << 20,
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        expect((await db2.query("SELECT count(*) AS c FROM cold_tail")).rows()).toEqual([
          { c: 25 },
        ]);
        expect(
          (await db2.query("SELECT id, v FROM cold_tail WHERE k = 'cold-key-17'")).rows(),
        ).toEqual([{ id: 17, v: 1700 }]);
        expect((await db2.checkIntegrity()).ok).toBe(true);
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  });

  it("keeps FTS tables intact across dead-group drops, verbatim tail relocation, and reopen", async () => {
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({
      backend,
      memoryLimitBytes: 64 << 20,
    });
    try {
      await db.execute("CREATE TABLE filler (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE articles (id INTEGER PRIMARY KEY, title TEXT, body TEXT)");

      // Fill > 1 MiB across filler + flush it to disk before writing articles at the high-water mark.
      const noise = (seed: number): string => {
        let s = "";
        let x = seed | 1;
        for (let i = 0; i < 400; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };
      for (let b = 0; b < 5; b++) {
        await db.insert(
          "filler",
          Array.from({ length: 500 }, (_, i) => {
            const id = b * 500 + i + 1;
            return { id, body: noise(id) };
          }),
        );
      }
      // Flush filler cleanly to data extents first, then write articles at the tail.
      await db.compact({ tableName: "filler" });

      await db.insert("articles", [
        { id: 1, title: "Minnow Storage", body: "columnar extent space compaction" },
        { id: 2, title: "Query Planner", body: "vectorized hash join execution" },
        { id: 3, title: "Full Text Search", body: "bm25 ranking with prefix matching" },
      ]);
      await db.compact({ tableName: "articles" });

      // Trigger FTS query to materialize FTS index on articles.
      const beforeMatch = (
        await db.query<{ id: number }>(
          "SELECT id FROM articles WHERE MATCH(body) AGAINST $1 ORDER BY id",
          ["compaction"],
        )
      ).rows();
      expect(beforeMatch).toEqual([{ id: 1 }]);

      // Delete filler and one article, then compact.
      await db.execute("DROP TABLE filler");
      await db.execute("DELETE FROM articles WHERE id = 2");

      const report = await db.compact();
      expect(report.bytesBefore).toBeGreaterThan(500_000);
      expect(report.bytesAfter).toBeLessThan(report.bytesBefore * 0.4);

      // Verify both SQL and FTS MATCH/BM25 agree after compaction.
      expect(
        (
          await db.query<{ id: number }>(
            "SELECT id FROM articles WHERE MATCH(body) AGAINST $1 ORDER BY id",
            ["compaction"],
          )
        ).rows(),
      ).toEqual([{ id: 1 }]);
      expect(
        (
          await db.query<{ id: number }>(
            "SELECT id FROM articles WHERE MATCH(body) AGAINST $1 ORDER BY id",
            ["vectorized"],
          )
        ).rows(),
      ).toEqual([]);
      expect(
        (
          await db.query<{ id: number }>(
            "SELECT id FROM articles WHERE MATCH(body) AGAINST $1 ORDER BY id",
            ["rank*"],
          )
        ).rows(),
      ).toEqual([{ id: 3 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
    } finally {
      await db.close();
    }

    // Reopen on the same backend and verify FTS + SQL still match.
    const db2 = await MinnowDatabase.open({
      backend,
      memoryLimitBytes: 64 << 20,
    });
    try {
      expect(
        (
          await db2.query<{ id: number }>(
            "SELECT id FROM articles WHERE MATCH(body) AGAINST $1 ORDER BY id",
            ["compaction"],
          )
        ).rows(),
      ).toEqual([{ id: 1 }]);
      expect((await db2.query("SELECT id FROM articles ORDER BY id")).rows()).toEqual([
        { id: 1 },
        { id: 3 },
      ]);
      expect((await db2.checkIntegrity()).ok).toBe(true);
    } finally {
      await db2.close();
    }
  });

  it("preserves MVCC isolation for concurrent pinned cursors while db.compact() rewrites groups", async () => {
    const owner = await publicOwner({
      memtableRows: 256,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE log (id INTEGER PRIMARY KEY, msg TEXT)");
      await db.insert(
        "log",
        Array.from({ length: 1024 }, (_, i) => ({
          id: i + 1,
          msg: `entry-${String(i + 1)}`,
        })),
      );
      await owner.core.harness.path.recycleLog();
      await db.execute("DELETE FROM log WHERE id % 2 = 0");
      await owner.core.harness.path.recycleLog();

      // Open a cursor pinned to the pre-compaction snapshot and read only the first frame.
      const cursor = db.cursor<{ id: number; msg: string }>(
        "SELECT id, msg FROM log ORDER BY id",
        [],
        { prefetchBytes: 1024 },
      );
      const seen: Array<{ id: number; msg: string }> = [];
      const firstFrame = await cursor.next();
      if (firstFrame.done === true) throw new Error("Expected first cursor frame");
      seen.push(...firstFrame.value.rows());

      // Run compact() while the cursor is still open and pinned on the pre-compaction groups.
      const report = await db.compact({ tableName: "log" });
      expect(report.groupsRewritten).toBeGreaterThan(0);

      // Drain the rest of the cursor — it must read its exact pre-compaction snapshot cleanly.
      for (;;) {
        const frame = await cursor.next();
        if (frame.done) break;
        seen.push(...frame.value.rows());
      }
      expect(seen.length).toBe(512);
      expect(seen[0]?.id).toBe(1);
      expect(seen[seen.length - 1]?.id).toBe(1023);

      // New queries see the compacted table and integrity passes.
      expect((await db.query("SELECT count(*) AS c FROM log")).rows()).toEqual([{ c: 512 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("enforces public db.compact() API contract: unknown table, AbortSignal, idempotent clean compact, non-resendable", async () => {
    const idle = { transaction: "idle" as const, unresolvedControl: 0 };
    expect(isResendable({ t: "admin", op: "compact" }, idle)).toBe(false);

    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    try {
      await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
      await db.insert("t", [
        { id: 1, v: "a" },
        { id: 2, v: "b" },
      ]);

      await expect(db.compact({ tableName: "missing_table" })).rejects.toThrow(/does not exist/u);

      const aborted = new AbortController();
      aborted.abort(new Error("cancelled-compact"));
      await expect(db.compact({ signal: aborted.signal })).rejects.toThrow("cancelled-compact");

      const first = await db.compact();
      expect(first.bytesAfter).toBeGreaterThanOrEqual(0);

      // Second compact on an already-clean database is a clean no-op.
      const second = await db.compact();
      expect(second.groupsDropped).toBe(0);
      expect(second.groupsRewritten).toBe(0);
      expect(second.groupsCreated).toBe(0);
      expect(second.groupsRelocated).toBe(0);
      expect(second.tablesCompacted).toBe(0);

      expect((await db.query("SELECT id, v FROM t ORDER BY id")).rows()).toEqual([
        { id: 1, v: "a" },
        { id: 2, v: "b" },
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
    } finally {
      await db.close();
    }
  });

  it("compacts tables across ALTER TABLE ADD/DROP COLUMN, wide/out-of-line values (>64 KiB), NUMERIC(38,6), TIMESTAMP, JSONB, arrays, and re-inserted UNIQUE keys", async () => {
    const owner = await publicOwner({
      memtableRows: 64,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute(
        "CREATE TABLE complex (id INTEGER PRIMARY KEY, ukey TEXT UNIQUE, amt NUMERIC(38,6), ts TIMESTAMP, doc JSONB, tags TEXT[], drop_me TEXT, big TEXT)",
      );
      const huge = "Z".repeat(80 * 1024); // > 64 KiB out-of-line large value
      await db.insert(
        "complex",
        Array.from({ length: 120 }, (_, i) => ({
          id: i + 1,
          ukey: `u-${String(i + 1)}`,
          amt: `${String(100000000000000000000n + BigInt(i))}.123456`,
          ts: `2026-01-01T00:${String(Math.floor(i / 60)).padStart(2, "0")}:${String(i % 60).padStart(2, "0")}.000000Z`,
          doc: JSON.stringify({ n: i + 1, ok: i % 2 === 0 }),
          tags: [`t${String(i % 5)}`, "all"],
          drop_me: `obsolete-${String(i)}`,
          big: i === 110 ? huge : `small-${String(i)}`,
        })),
      );
      await owner.core.harness.path.recycleLog();

      // Schema evolution: ADD COLUMN with DEFAULT + DROP COLUMN, delete 80 rows, re-insert a deleted UNIQUE key.
      await db.execute("ALTER TABLE complex ADD COLUMN status TEXT DEFAULT 'active'");
      await db.execute("ALTER TABLE complex DROP COLUMN drop_me");
      await db.execute("DELETE FROM complex WHERE id <= 80");
      await db.insert("complex", [
        {
          id: 200,
          ukey: "u-5", // reused UNIQUE key from deleted id=5
          amt: "999999999999999999999.654321",
          ts: "2026-06-15T12:34:56.123456Z",
          doc: JSON.stringify({ reused: true }),
          tags: ["reused"],
          big: "reused-big",
          status: "custom",
        },
      ]);

      const report = await db.compact({ tableName: "complex" });
      expect(report.groupsRewritten + report.groupsDropped).toBeGreaterThan(0);

      // Compact a second time (after gzip compression) to ensure re-compacting compressed groups works.
      await db.execute("DELETE FROM complex WHERE id = 81");
      const second = await db.compact({ tableName: "complex" });
      expect(second.groupsRewritten).toBeGreaterThan(0);

      expect((await db.query("SELECT count(*) AS c FROM complex")).rows()).toEqual([{ c: 40 }]);
      expect(
        (await db.query("SELECT id, amt, status FROM complex WHERE ukey = 'u-5'")).rows(),
      ).toEqual([{ id: 200, amt: "999999999999999999999.654321", status: "custom" }]);
      expect(
        (
          await db.query("SELECT id, status, length(big) AS len FROM complex WHERE id = 111")
        ).rows(),
      ).toEqual([{ id: 111, status: "active", len: 80 * 1024 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("relocates explicit catalog FTS trees (MFTJ1/MFTD1/MFTT1) verbatim and shrinks dataBytes while preserving FTS postings", async () => {
    const owner = await publicOwner({
      memtableRows: 512,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE bulk (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)");

      const noise = (seed: number): string => {
        let s = "";
        let x = seed | 1;
        for (let i = 0; i < 400; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };
      for (let b = 0; b < 5; b++) {
        await db.insert(
          "bulk",
          Array.from({ length: 512 }, (_, i) => ({
            id: b * 512 + i + 1,
            body: noise(b * 512 + i + 1),
          })),
        );
      }
      await owner.core.harness.path.recycleLog();

      // Register an explicit catalog FTS declaration on notes.body so MFTJ1/MFTD1/MFTT1 trees are built at the tail.
      const notesTable = owner.core.harness.path.catalog.tableByName("notes");
      if (notesTable === undefined) throw new Error("Expected notes table");
      const bodyCol = notesTable.columns.find((c) => c.name === "body");
      if (bodyCol === undefined) throw new Error("Expected body column");
      const { id: ftsId, ...ftsInput } = ftsDef(1, notesTable.id, bodyCol.id);
      void ftsId;
      await owner.core.write((s) => s.changeCatalog({ kind: "createFts", fts: ftsInput }));

      await db.insert("notes", [
        { id: 1, body: "alpha beta gamma compaction" },
        { id: 2, body: "delta epsilon zeta" },
        { id: 3, body: "eta theta compaction prefix" },
      ]);
      await owner.core.harness.path.recycleLog();
      expect(owner.core.harness.path.state().root.fts.checkpoint).not.toBeNull();

      await db.execute("DROP TABLE bulk");
      await db.execute("DELETE FROM notes WHERE id = 2");

      const beforeBytes = owner.core.harness.space.stats.dataBytes;
      expect(beforeBytes).toBeGreaterThan(800_000);

      const report = await db.compact();
      expect(report.bytesAfter).toBeLessThan(beforeBytes * 0.25);
      expect(owner.core.harness.path.state().root.fts.checkpoint).not.toBeNull();
      expect(
        (
          await db.query<{ id: number }>(
            "SELECT id FROM notes WHERE MATCH(body) AGAINST $1 ORDER BY id",
            ["compaction"],
          )
        ).rows(),
      ).toEqual([{ id: 1 }, { id: 3 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("does not race with background index merge scheduling during db.compact() (Round 6 B1)", async () => {
    const owner = await publicOwner({ memtableRows: 64, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE idx_race (id INTEGER PRIMARY KEY, k TEXT, v INTEGER)");
      await db.execute("CREATE INDEX idx_race_k ON idx_race (k)");

      // Write 7 flushed batches (7 index runs) + 1 unflushed batch so db.compact()'s initial flush
      // hits the default fan-in of 8 runs and would schedule a background index merge concurrently.
      for (let b = 0; b < 8; b++) {
        await db.insert(
          "idx_race",
          Array.from({ length: 64 }, (_, i) => {
            const id = b * 64 + i + 1;
            return { id, k: `key-${String(id)}`, v: id * 3 };
          }),
        );
      }

      // Repeated compactions must never throw "Merge credit is already in use".
      for (let round = 0; round < 4; round++) {
        await db.execute(
          `DELETE FROM idx_race WHERE id > ${String(round * 32)} AND id <= ${String((round + 1) * 32)}`,
        );
        const report = await db.compact();
        expect(report.bytesAfter).toBeGreaterThan(0);
      }

      expect((await db.query("SELECT count(*) AS c FROM idx_race")).rows()).toEqual([{ c: 384 }]);
      expect((await db.query("SELECT id, v FROM idx_race WHERE k = 'key-400'")).rows()).toEqual([
        { id: 400, v: 1200 },
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("keeps compacted row groups byte-bounded so tight-cap scans succeed after db.compact() (Round 6 B2)", async () => {
    const backend = new MemoryBackend();
    const db = await MinnowDatabase.open({
      backend,
      memoryLimitBytes: 32 << 20,
    });
    try {
      await db.execute("CREATE TABLE wide_cap (id INTEGER PRIMARY KEY, body TEXT)");
      const noise = (seed: number): string => {
        let s = "";
        let x = (seed * 2654435761) >>> 0;
        for (let i = 0; i < 8192; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };
      // 1,600 rows x 8 KiB = ~12.8 MiB uncompressed across multiple batches.
      for (let b = 0; b < 8; b++) {
        await db.insert(
          "wide_cap",
          Array.from({ length: 200 }, (_, i) => {
            const id = b * 200 + i + 1;
            return { id, body: noise(id) };
          }),
        );
      }

      // Delete 10% across all groups, then compact under a 32 MiB cap.
      await db.execute("DELETE FROM wide_cap WHERE id % 10 = 0");
      await db.compact();

      // Scans, ordering, and LIKE must all succeed without MemoryAdmissionError.
      const agg = (
        await db.query<{ c: number; total: number }>(
          "SELECT count(*) AS c, sum(length(body)) AS total FROM wide_cap",
        )
      ).rows();
      expect(agg).toEqual([{ c: 1440, total: 1440 * 8192 }]);

      const ordered = (
        await db.query<{ id: number }>("SELECT id FROM wide_cap ORDER BY id DESC LIMIT 3")
      ).rows();
      expect(ordered).toEqual([{ id: 1599 }, { id: 1598 }, { id: 1597 }]);

      const liked = (
        await db.query<{ c: number }>("SELECT count(*) AS c FROM wide_cap WHERE body LIKE '%!%'")
      ).rows();
      expect(liked[0]?.c).toBeGreaterThan(0);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
    } finally {
      await db.close();
    }
  });

  it("converges without file blowup or tail-relocation ping-pong on repeated db.compact() (Round 6 B3)", async () => {
    const owner = await publicOwner({ memtableRows: 256, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE wide_conv (id INTEGER PRIMARY KEY, body TEXT)");
      const noise = (seed: number): string => {
        let s = "";
        let x = (seed * 2246822519) >>> 0;
        for (let i = 0; i < 4096; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };
      // 10 groups x 256 rows x 4 KiB = ~10 MiB.
      for (let b = 0; b < 10; b++) {
        await db.insert(
          "wide_conv",
          Array.from({ length: 256 }, (_, i) => {
            const id = b * 256 + i + 1;
            return { id, body: noise(id) };
          }),
        );
      }
      await owner.core.harness.path.recycleLog();

      // Delete 15% across all groups.
      await db.execute("DELETE FROM wide_conv WHERE id % 7 = 0");
      const beforeFirst = owner.core.harness.space.stats.dataBytes;
      const r1 = await db.compact();

      // Must not balloon the backing file (previously grew ~2.8x).
      expect(r1.bytesAfter).toBeLessThanOrEqual(Math.ceil(beforeFirst * 1.25));

      // Repeated compactions must converge cleanly and become idempotent no-ops (no ping-pong).
      let prevBytes = r1.bytesAfter;
      for (let i = 0; i < 4; i++) {
        const next = await db.compact();
        expect(next.bytesAfter).toBeLessThanOrEqual(prevBytes);
        prevBytes = next.bytesAfter;
      }
      const settled = await db.compact();
      expect(settled.groupsDropped).toBe(0);
      expect(settled.groupsRewritten).toBe(0);
      expect(settled.groupsRelocated).toBe(0);
      expect(settled.indexRunsMerged).toBe(0);
      expect(settled.bytesAfter).toBe(prevBytes);

      const remaining = 2560 - Math.floor(2560 / 7);
      expect((await db.query("SELECT count(*) AS c FROM wide_conv")).rows()).toEqual([
        { c: remaining },
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("terminates without livelocking on compressible and dictionary-encoded text in auto, explicit, and post-reopen compaction (Round 7 N1)", async () => {
    const owner = await publicOwner({ memtableRows: 256, capBytes: 32 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE comp_txt (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE dict_txt (id INTEGER PRIMARY KEY, body TEXT)");

      // Highly compressible 3 KiB strings (16 batches x 256 = 4,096 rows = 12 MiB decoded, < 300 KiB stored).
      const compBody = "compressible-segment-".repeat(145);
      for (let b = 0; b < 16; b++) {
        await db.insert(
          "comp_txt",
          Array.from({ length: 256 }, (_, i) => ({
            id: b * 256 + i + 1,
            body: `${compBody}${String((b * 256 + i) % 16)}`,
          })),
        );
      }

      // Low-cardinality dictionary-encoded 2 KiB strings with zero deletes (16 batches x 256 = 4,096 rows = 8 MiB decoded).
      const dictPool = Array.from(
        { length: 8 },
        (_, k) => `dict-entry-${String(k)}-` + "x".repeat(2020),
      );
      for (let b = 0; b < 16; b++) {
        await db.insert(
          "dict_txt",
          Array.from({ length: 256 }, (_, i) => ({
            id: b * 256 + i + 1,
            body: dictPool[i % dictPool.length] ?? "",
          })),
        );
      }

      // Trigger background auto-compaction on comp_txt via 60% delete and confirm it settles cleanly.
      await db.execute("DELETE FROM comp_txt WHERE id % 5 <> 0");
      await owner.core.harness.path.recycleLog();
      await waitFor(() => owner.core.harness.path.maintenance.compactions > 0, 5000);

      // Let background compaction settle (unchanged for 200ms) and assert pass count stops climbing.
      let lastPasses = owner.core.harness.path.maintenance.compactions;
      let stableSince = performance.now();
      await waitFor(() => {
        const cur = owner.core.harness.path.maintenance.compactions;
        if (cur !== lastPasses) {
          lastPasses = cur;
          stableSince = performance.now();
          return false;
        }
        return performance.now() - stableSince >= 200;
      }, 5000);
      const settledPasses = owner.core.harness.path.maintenance.compactions;
      await new Promise((resolve) => setTimeout(resolve, 250));
      expect(owner.core.harness.path.maintenance.compactions).toBe(settledPasses);
      expect(settledPasses).toBeLessThan(30);

      // Explicit db.compact() on both tables (including zero-delete dict_txt) must terminate fast & idempotently.
      const r1 = await db.compact();
      const r2 = await db.compact();
      expect(r2.groupsDropped).toBe(0);
      expect(r2.groupsRewritten).toBe(0);
      expect(r2.groupsRelocated).toBe(0);
      expect(r2.indexRunsMerged).toBe(0);
      expect(r2.bytesAfter).toBe(r1.bytesAfter);

      // Queries under the 32 MiB cap must still succeed cleanly.
      expect((await db.query("SELECT count(*) AS c FROM comp_txt")).rows()).toEqual([
        { c: Math.floor(4096 / 5) },
      ]);
      expect((await db.query("SELECT count(*) AS c FROM dict_txt")).rows()).toEqual([{ c: 4096 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();

      // Reopen (clearing in-memory decoded byte cache) and verify background auto-compaction
      // settles with zero livelock and explicit db.compact() converges cleanly to a no-op.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        memtableRows: 256,
        capBytes: 32 << 20,
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        // Trigger a tiny write so background auto-compaction runs on the reopened DB without cached decoded sizes.
        await db2.insert("dict_txt", [{ id: 99_999, body: dictPool[0] ?? "" }]);
        await reopened.core.harness.path.recycleLog();
        let bgLast = reopened.core.harness.path.maintenance.compactions;
        let bgStableSince = performance.now();
        await waitFor(() => {
          const cur = reopened.core.harness.path.maintenance.compactions;
          if (cur !== bgLast) {
            bgLast = cur;
            bgStableSince = performance.now();
            return false;
          }
          return performance.now() - bgStableSince >= 200;
        }, 5000);
        const bgSettled = reopened.core.harness.path.maintenance.compactions;
        await new Promise((resolve) => setTimeout(resolve, 200));
        expect(reopened.core.harness.path.maintenance.compactions).toBe(bgSettled);
        expect(bgSettled).toBeLessThan(15);

        const beforeReopenBytes = reopened.core.harness.space.stats.dataBytes;
        const r3 = await db2.compact();
        expect(r3.bytesAfter).toBeLessThanOrEqual(beforeReopenBytes + 128 * 1024);
        const r4 = await db2.compact();
        expect(r4.groupsRewritten).toBe(0);
        expect(r4.groupsRelocated).toBe(0);
        expect(r4.bytesAfter).toBe(r3.bytesAfter);
        expect((await db2.query("SELECT count(*) AS c FROM dict_txt")).rows()).toEqual([
          { c: 4097 },
        ]);
        expect(await db2.checkIntegrity()).toMatchObject({
          ok: true,
          storageOk: true,
          issues: [],
        });
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  });

  it("never balloons or repeats work on FTS churn after DROP TABLE or small churned tables (Round 7 N2 & N3)", async () => {
    const owner = await publicOwner({ memtableRows: 128, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE fts_docs (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE small_idx (id INTEGER PRIMARY KEY, k TEXT, v INTEGER)");
      await db.execute("CREATE INDEX small_idx_k ON small_idx (k)");
      await db.execute("CREATE TABLE temp_drop (id INTEGER PRIMARY KEY, body TEXT)");

      const docsTable = owner.core.harness.path.catalog.tableByName("fts_docs");
      if (docsTable === undefined) throw new Error("Expected fts_docs table");
      const bodyCol = docsTable.columns.find((c) => c.name === "body");
      if (bodyCol === undefined) throw new Error("Expected body column");
      const { id: ftsId, ...ftsInput } = ftsDef(1, docsTable.id, bodyCol.id);
      void ftsId;
      await owner.core.write((s) => s.changeCatalog({ kind: "createFts", fts: ftsInput }));

      // Interleave temp_drop inserts with multi-commit FTS journal churn and small_idx churn.
      for (let b = 0; b < 8; b++) {
        await db.insert(
          "temp_drop",
          Array.from({ length: 64 }, (_, i) => ({
            id: b * 64 + i + 1,
            body: `drop-payload-${String(b)}-${String(i)}-` + "z".repeat(400),
          })),
        );
        await db.insert(
          "fts_docs",
          Array.from({ length: 20 }, (_, i) => {
            const id = b * 20 + i + 1;
            return { id, body: `document ${String(id)} token_${String(b)} searchword alpha` };
          }),
        );
        await db.insert(
          "small_idx",
          Array.from({ length: 64 }, (_, i) => {
            const id = b * 64 + i + 1;
            return { id, k: `k-${String(id)}`, v: id };
          }),
        );
      }
      await db.execute("DELETE FROM small_idx WHERE id % 3 = 0");
      await db.execute("DELETE FROM fts_docs WHERE id % 4 = 0");
      // Multi-round churn on small_idx before DROP TABLE to stress N3 convergence.
      for (let round = 0; round < 3; round++) {
        await db.insert(
          "small_idx",
          Array.from({ length: 48 }, (_, i) => {
            const id = 10_000 + round * 100 + i;
            return { id, k: `churn-${String(id)}`, v: id };
          }),
        );
        await db.execute(
          `DELETE FROM small_idx WHERE id >= ${String(10_000 + round * 100)} AND id % 2 = 0`,
        );
      }
      await db.execute("DROP TABLE temp_drop");
      await owner.core.harness.path.recycleLog();

      const beforeBytes = owner.core.harness.space.stats.dataBytes;
      const first = await db.compact();
      // N2: FTS checkpoint relocation must never balloon the file.
      expect(first.bytesAfter).toBeLessThanOrEqual(Math.ceil(beforeBytes * 1.15));

      // N2 & N3: repeated idle compactions must converge cleanly to a true no-op with zero oscillation.
      let prev = first.bytesAfter;
      for (let i = 0; i < 3; i++) {
        const next = await db.compact();
        expect(next.bytesAfter).toBeLessThanOrEqual(prev);
        prev = next.bytesAfter;
      }
      const idle = await db.compact();
      expect(idle.groupsDropped).toBe(0);
      expect(idle.groupsRewritten).toBe(0);
      expect(idle.groupsRelocated).toBe(0);
      expect(idle.indexRunsMerged).toBe(0);
      expect(idle.bytesAfter).toBe(prev);

      expect(
        (
          await db.query<{ c: number }>(
            "SELECT count(*) AS c FROM fts_docs WHERE MATCH(body) AGAINST $1",
            ["searchword"],
          )
        ).rows(),
      ).toEqual([{ c: 120 }]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("keeps second idle db.compact() strictly monotonic with zero hidden I/O on flushed burst groups, narrow multi-index tables, and post-reopen dictionary tables (Round 8 R8-1 & Round 9)", async () => {
    const owner = await publicOwner({ memtableRows: 512, capBytes: 64 << 20 });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE bursts (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute(
        "CREATE TABLE narrow_idx (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER)",
      );
      await db.execute("CREATE INDEX narrow_idx_a ON narrow_idx (a)");
      await db.execute("CREATE INDEX narrow_idx_b ON narrow_idx (b)");
      await db.execute("CREATE INDEX narrow_idx_c ON narrow_idx (c)");
      await db.execute("CREATE TABLE reopen_dict (id INTEGER PRIMARY KEY, body TEXT)");
      await db.execute("CREATE TABLE mixed_comp (id INTEGER PRIMARY KEY, k INTEGER, body TEXT)");
      await db.execute("CREATE INDEX mixed_comp_k ON mixed_comp (k)");

      const noise = (seed: number, len: number): string => {
        let s = "";
        let x = (seed * 2654435761) >>> 0;
        for (let i = 0; i < len; i++) {
          x = (Math.imul(x, 1664525) + 1013904223) >>> 0;
          s += String.fromCharCode(33 + (x % 90));
        }
        return s;
      };

      // 8 flushed bursts of ~3 MiB each (1.5x the 2 MiB group cap) of incompressible 8 KiB rows.
      // Flushing each burst guarantees separate oversized durable groups that split into full +
      // remainder groups during Phase 1 (reproducing Round 8 R8-1).
      for (let b = 0; b < 8; b++) {
        await db.insert(
          "bursts",
          Array.from({ length: 384 }, (_, i) => {
            const id = b * 384 + i + 1;
            return { id, body: noise(id, 8192) };
          }),
        );
        await owner.core.harness.path.recycleLog();
      }
      // 16,000 narrow integer rows across 16 flushed batches with 3 secondary indexes.
      for (let b = 0; b < 16; b++) {
        await db.insert(
          "narrow_idx",
          Array.from({ length: 1000 }, (_, i) => {
            const id = b * 1000 + i + 1;
            return { id, a: id % 97, b: id % 193, c: id * 7 };
          }),
        );
        await owner.core.harness.path.recycleLog();
      }

      // Low-cardinality 2 KiB text in 6 bursts + 6 small commits for post-reopen Call 2 check.
      const dictPool = Array.from(
        { length: 8 },
        (_, k) => `reopen_dict_${String(k)}_` + "m".repeat(2020),
      );
      let dictId = 1;
      for (let b = 0; b < 6; b++) {
        await db.insert(
          "reopen_dict",
          Array.from({ length: 400 }, () => ({
            id: dictId++,
            body: dictPool[dictId % dictPool.length] ?? "",
          })),
        );
        await owner.core.harness.path.recycleLog();
      }
      for (let b = 0; b < 6; b++) {
        await db.insert(
          "reopen_dict",
          Array.from({ length: 40 }, () => ({
            id: dictId++,
            body: dictPool[dictId % dictPool.length] ?? "",
          })),
        );
        await owner.core.harness.path.recycleLog();
      }

      // Mixed-compressibility table (half compressible/dict text, half incompressible random text,
      // 1/3 deleted) to pin Round 11 R11-1: post-reopen Call 1 must do 0 rewrites and 0 growth.
      let mixedId = 1;
      for (let b = 0; b < 10; b++) {
        await db.insert(
          "mixed_comp",
          Array.from({ length: 512 }, (_, i) => {
            const id = mixedId++;
            const body =
              i % 2 === 0 ? (dictPool[i % dictPool.length] ?? "").slice(0, 1024) : noise(id, 1024);
            return { id, k: id % 41, body };
          }),
        );
        await owner.core.harness.path.recycleLog();
      }

      // Scattered deletes on bursts, narrow_idx, and mixed_comp.
      await db.execute("DELETE FROM bursts WHERE id % 10 = 0");
      await db.execute("DELETE FROM narrow_idx WHERE id % 10 = 0");
      await db.execute("DELETE FROM mixed_comp WHERE id % 3 = 0");
      await owner.core.harness.path.recycleLog();

      const beforeBytes = owner.core.harness.space.stats.dataBytes;
      const r1 = await db.compact();
      expect(r1.bytesAfter).toBeLessThanOrEqual(Math.ceil(beforeBytes * 1.35));

      // Call 2 must NEVER grow the file, must report zero work, and must NOT perform hidden
      // copy-then-abort tail relocation I/O (`platformReads` & `bytesRead` delta === 0).
      const readsBefore2 = owner.core.harness.space.stats.cache.platformReads;
      const bytesReadBefore2 = owner.core.harness.space.stats.cache.bytesRead;
      const r2 = await db.compact();
      const readsAfter2 = owner.core.harness.space.stats.cache.platformReads;
      const bytesReadAfter2 = owner.core.harness.space.stats.cache.bytesRead;

      expect(r2.bytesAfter).toBeLessThanOrEqual(r1.bytesAfter);
      expect(r2.groupsDropped).toBe(0);
      expect(r2.groupsRewritten).toBe(0);
      expect(r2.groupsRelocated).toBe(0);
      expect(r2.indexRunsMerged).toBe(0);
      expect(r2.tablesCompacted).toBe(0);
      expect(readsAfter2 - readsBefore2).toBe(0);
      expect(bytesReadAfter2 - bytesReadBefore2).toBe(0);

      expect((await db.query("SELECT count(*) AS c FROM bursts")).rows()).toEqual([
        { c: 8 * 384 - Math.floor((8 * 384) / 10) },
      ]);
      expect((await db.query("SELECT count(*) AS c FROM narrow_idx")).rows()).toEqual([
        { c: 14_400 },
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();

      // Reopen (clearing in-memory decoded byte cache and no-op memos) and verify BOTH Call 1
      // AND Call 2 after reopen do not trigger deferred growth or rewrites.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        memtableRows: 512,
        capBytes: 64 << 20,
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        const rr1 = await db2.compact();
        expect(rr1.bytesAfter).toBeLessThanOrEqual(r2.bytesAfter);
        expect(rr1.groupsDropped).toBe(0);
        expect(rr1.groupsRewritten).toBe(0);

        const rReadsBefore = reopened.core.harness.space.stats.cache.platformReads;
        const rBytesReadBefore = reopened.core.harness.space.stats.cache.bytesRead;
        const rr2 = await db2.compact();
        const rReadsAfter = reopened.core.harness.space.stats.cache.platformReads;
        const rBytesReadAfter = reopened.core.harness.space.stats.cache.bytesRead;

        expect(rr2.bytesAfter).toBeLessThanOrEqual(rr1.bytesAfter);
        expect(rr2.groupsDropped).toBe(0);
        expect(rr2.groupsRewritten).toBe(0);
        expect(rr2.groupsRelocated).toBe(0);
        expect(rr2.indexRunsMerged).toBe(0);
        expect(rReadsAfter - rReadsBefore).toBe(0);
        expect(rBytesReadAfter - rBytesReadBefore).toBe(0);
        expect((await db2.query("SELECT count(*) AS c FROM reopen_dict")).rows()).toEqual([
          { c: dictId - 1 },
        ]);
        expect((await db2.query("SELECT count(*) AS c FROM mixed_comp")).rows()).toEqual([
          { c: mixedId - 1 - Math.floor((mixedId - 1) / 3) },
        ]);
        expect(await db2.checkIntegrity()).toMatchObject({
          ok: true,
          storageOk: true,
          issues: [],
        });
        await reopened.core.harness.space.audit();
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  });

  it("pins R11-1 (mixed-compressibility reopen 0-rewrite) and R12-1 (compressible drip stability) at default memtableRows", async () => {
    // Default memtableRows (65,536): exercises the real production smallCap (1,024 rows) where
    // compressed/dictionary 2 MiB decoded groups hold < 1,024 rows and small stored bytes.
    const owner = await publicOwner({
      capBytes: 128 << 20,
      tuning: { compaction: { mode: "auto" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute(
        "CREATE TABLE dict50 (id INTEGER PRIMARY KEY, k INTEGER, body TEXT NOT NULL)",
      );
      await db.execute("CREATE INDEX idx_dict50_k ON dict50 (k)");
      await db.execute("CREATE TABLE comp_drip (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");

      const dict1k = Array.from({ length: 8 }, (_, k) => `dict1k_${String(k)}_` + "d".repeat(1010));
      const dict2k = Array.from({ length: 8 }, (_, k) => `dict2k_${String(k)}_` + "x".repeat(2030));
      const noise = (seed: number, len: number): string => {
        let s = seed | 0;
        let out = "";
        while (out.length < len) {
          s = (Math.imul(s, 1664525) + 1013904223) | 0;
          out += ((s >>> 0) % 36).toString(36);
        }
        return out.slice(0, len);
      };

      // R11-1 workload: half dictionary text, half incompressible noise, 1,992 rows × 16 bursts
      // with a secondary index and 1/3 deleted.
      let nextMixed = 1;
      for (let b = 0; b < 16; b++) {
        await db.insert(
          "dict50",
          Array.from({ length: 1992 }, (_, i) => {
            const id = nextMixed++;
            const body = i % 2 === 0 ? (dict1k[i % dict1k.length] ?? "") : noise(id * 17, 1024);
            return { id, k: id % 97, body };
          }),
        );
        await owner.core.harness.path.recycleLog();
      }
      await db.execute("DELETE FROM dict50 WHERE id % 3 = 0");
      await owner.core.harness.path.recycleLog();

      // R12-1 workload: 2 KiB dictionary-encoded text, 2,050 rows × 10 bursts, 10% deleted.
      let nextDrip = 1;
      for (let b = 0; b < 10; b++) {
        await db.insert(
          "comp_drip",
          Array.from({ length: 2050 }, () => {
            const id = nextDrip++;
            return { id, body: dict2k[id % dict2k.length] ?? "" };
          }),
        );
        await owner.core.harness.path.recycleLog();
      }
      await db.execute("DELETE FROM comp_drip WHERE id % 10 = 0");
      await owner.core.harness.path.recycleLog();

      // First explicit full compaction settles both tables; second is a zero-work no-op.
      const r1 = await db.compact();
      const r2 = await db.compact();
      expect(r2.bytesAfter).toBeLessThanOrEqual(r1.bytesAfter);
      expect(r2.groupsRewritten).toBe(0);
      expect(r2.groupsDropped).toBe(0);

      // Reopen (clearing all in-memory caches) and verify R11-1: Call 1 after reopen does ZERO
      // rewrites and ZERO file growth on both mixed-compressibility and dictionary tables.
      await owner.close();
      const reopened = await publicOwner({
        core: owner.core,
        capBytes: 128 << 20,
        tuning: { compaction: { mode: "auto" } },
      });
      const db2 = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
      try {
        const rr1 = await db2.compact();
        expect(rr1.bytesAfter).toBeLessThanOrEqual(r2.bytesAfter);
        expect(rr1.groupsDropped).toBe(0);
        expect(rr1.groupsRewritten).toBe(0);

        // R12-1 explicit check: deleting 1 row and compacting `comp_drip` must rewrite only the
        // touched group (<= 2), NOT the whole table's 10–20 compressed groups.
        await db2.execute("DELETE FROM comp_drip WHERE id = 1");
        await reopened.core.harness.path.recycleLog();
        const afterOne = await db2.compact({ tableName: "comp_drip" });
        expect(afterOne.groupsRewritten).toBeLessThanOrEqual(2);

        // R12-1 background auto-compaction drip check: 15 flushed 1-row deletes on `comp_drip`
        // must NOT trigger background rewrite storms (file growth <= 1.5×, reads <= 5 MiB).
        const baseData = reopened.core.harness.space.stats.dataBytes;
        const baseReadBytes = reopened.core.harness.space.stats.cache.bytesRead;
        let maxData = baseData;
        for (let step = 0; step < 15; step++) {
          const victim = 2 + step * 100;
          await db2.execute("DELETE FROM comp_drip WHERE id = $1", [victim]);
          await reopened.core.harness.path.recycleLog();
          await new Promise((resolve) => setTimeout(resolve, 15));
          maxData = Math.max(maxData, reopened.core.harness.space.stats.dataBytes);
        }
        await reopened.core.harness.path.quiesce();
        const dripReadBytes = reopened.core.harness.space.stats.cache.bytesRead - baseReadBytes;
        expect(maxData).toBeLessThanOrEqual(Math.ceil(baseData * 1.5));
        expect(dripReadBytes).toBeLessThanOrEqual(5 * 1024 * 1024);

        expect(await db2.checkIntegrity()).toMatchObject({
          ok: true,
          storageOk: true,
          issues: [],
        });
        await reopened.core.harness.space.audit();
      } finally {
        await reopened.close();
      }
    } finally {
      await owner.close();
    }
  }, 60_000);

  it("pins R12-1 background auto-compaction stability on insert-only dictionary growth at default memtableRows (R13-2)", async () => {
    // Pins the background-planner half of R12-1 independently of explicit `db.compact()`:
    // 30 flushed bursts of 500 × 2 KiB dictionary-encoded rows (~1 MiB decoded, tiny stored
    // bytes) must NOT trigger background small-group rewrite storms when `decodedBytes` is
    // persisted and consulted by the background planner.
    const owner = await publicOwner({
      capBytes: 128 << 20,
      tuning: { compaction: { mode: "auto" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const path = owner.core.harness.path;
    const space = owner.core.harness.space;
    try {
      await db.execute("CREATE TABLE g (id INTEGER PRIMARY KEY, k INTEGER, body TEXT NOT NULL)");
      const dict2k = Array.from({ length: 8 }, (_, k) => `dict2k_${String(k)}_` + "x".repeat(2030));
      const settle = async (): Promise<void> => {
        let last = -1;
        let since = performance.now();
        const t0 = since;
        for (;;) {
          await new Promise((resolve) => setTimeout(resolve, 10));
          const cur = space.stats.cache.platformReads + path.maintenance.compactions;
          if (cur !== last) {
            last = cur;
            since = performance.now();
          } else if (performance.now() - since >= 120 || performance.now() - t0 > 10_000) {
            return;
          }
        }
      };

      const read0 = space.stats.cache.bytesRead;
      let id = 1;
      for (let f = 0; f < 30; f++) {
        await db.insert(
          "g",
          Array.from({ length: 500 }, () => ({
            id,
            k: id % 13,
            body: dict2k[id++ % dict2k.length] ?? "",
          })),
        );
        await path.recycleLog();
        await settle();
      }
      const readBytes = space.stats.cache.bytesRead - read0;
      expect(path.maintenance.groupsCompacted).toBe(0);
      expect(readBytes).toBeLessThanOrEqual(4 * 1024 * 1024);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await space.audit();
    } finally {
      await owner.close();
    }
  }, 60_000);

  it("serializes two concurrent compact() calls with a concurrent writer without slot-ownership or WAL-recycle races", async () => {
    const owner = await publicOwner({
      memtableRows: 128,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE race_tbl (id INTEGER PRIMARY KEY, body TEXT)");
      for (let b = 0; b < 6; b++) {
        await db.insert(
          "race_tbl",
          Array.from({ length: 128 }, (_, i) => ({
            id: b * 128 + i + 1,
            body: `seed-${String(b * 128 + i + 1)}-` + "x".repeat(256),
          })),
        );
      }
      await db.execute("DELETE FROM race_tbl WHERE id % 2 = 0");

      // Fire two overlapping compact() calls and a concurrent writer interleaving inserts/deletes.
      const writerDone = (async () => {
        for (let w = 0; w < 6; w++) {
          await db.insert(
            "race_tbl",
            Array.from({ length: 32 }, (_, i) => ({
              id: 10_000 + w * 32 + i,
              body: `concurrent-${String(w)}-${String(i)}`,
            })),
          );
          if (w % 2 === 1) {
            await db.execute("DELETE FROM race_tbl WHERE id >= $1 AND id < $2", [
              10_000 + (w - 1) * 32,
              10_000 + (w - 1) * 32 + 16,
            ]);
          }
        }
      })();
      const [r1, r2] = await Promise.all([db.compact(), db.compact(), writerDone]);
      expect(r1.bytesAfter).toBeGreaterThan(0);
      expect(r2.bytesAfter).toBeGreaterThan(0);

      // A final compact after all concurrent writes settle must see any late writes and remain clean.
      await db.compact();
      const expectedCount = 6 * 64 + 6 * 32 - 3 * 16;
      expect((await db.query("SELECT count(*) AS c FROM race_tbl")).rows()).toEqual([
        { c: expectedCount },
      ]);
      expect(owner.core.harness.path.failure).toBeNull();
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });

  it("flushes LSN-straddling frozen memtables down to frozenMemtables === 0 when idle", async () => {
    // Mirrors load_keyed_1m_strict (50k batches straddling 65,536-row memtable boundaries) at a
    // fast unit-test scale: 12 x 500-row batches over 640-row memtables so multiple frozen
    // memtables share their max LSN with the trailing live memtable.
    const owner = await publicOwner({
      memtableRows: 640,
      capBytes: 64 << 20,
      tuning: { merges: { mode: "manual" } },
    });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE bulk_straddle (id INTEGER PRIMARY KEY, v INTEGER)");
      for (let b = 0; b < 12; b++) {
        await db.insert(
          "bulk_straddle",
          Array.from({ length: 500 }, (_, i) => {
            const id = b * 500 + i + 1;
            return { id, v: id * 2 };
          }),
        );
      }
      // Without compact() or recycleLog(), going idle must freeze the straddling tail and flush
      // every frozen memtable down to 0.
      await waitFor(() => owner.core.harness.path.stats().frozenMemtables === 0, 5000);
      expect(owner.core.harness.path.stats().frozenMemtables).toBe(0);
      expect((await db.query("SELECT count(*) AS c FROM bulk_straddle")).rows()).toEqual([
        { c: 6000 },
      ]);
      expect((await db.query("SELECT v FROM bulk_straddle WHERE id = 5999")).rows()).toEqual([
        { v: 11_998 },
      ]);
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, storageOk: true, issues: [] });
      await owner.core.harness.space.audit();
    } finally {
      await owner.close();
    }
  });
});

describe("interaction simulator compaction coverage over next/", () => {
  const reach = createReach("interaction-compact over next/", INTERACTION_COMPACT_REACH);
  afterAll(() => {
    reach.assertReached();
  });

  it.each(seedsFor("interaction-compact", [0x5eed, 0xc0ffee]))(
    "matches shadow model across whole-database and per-table compact (seed %i)",
    async (seed) => {
      const plan = generateInteractionPlan(seed, {
        length: 80,
        connections: 2,
        tables: 2,
        keySpace: 16,
        compaction: true,
      });
      const owner = await publicOwner({ memtableRows: 16, capBytes: 64 << 20 });
      const clients = new Set<{
        protocol: ProtocolClient;
        db: MinnowDatabaseClient;
        port: MessagePort;
      }>();
      const connect = async () => {
        const channel = new MessageChannel();
        const protocol = new ProtocolClient();
        owner.server.accept(channel.port2);
        await protocol.connect(channel.port1);
        const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
        const entry = { protocol, db, port: channel.port1 };
        clients.add(entry);
        return entry;
      };
      const disconnect = async (entry: {
        protocol: ProtocolClient;
        db: MinnowDatabaseClient;
        port: MessagePort;
      }) => {
        clients.delete(entry);
        await entry.db.close().catch(() => undefined);
        entry.protocol.close();
        entry.port.close();
      };
      try {
        const result = await runInteractionPlan(plan, {
          keyForwarding: false,
          dropColumnTakesOwnObjects: true,
          open: async (): Promise<SimulatedConnection> => {
            let entry = await connect();
            return {
              execute: async (sql, params) => {
                const out = await entry.db.execute(positionalToNumbered(sql), params ?? []);
                return { kind: out.command.toLowerCase(), rowCount: out.affectedRows ?? 0 };
              },
              query: async (sql, params) => {
                const out = await entry.db.query(positionalToNumbered(sql), params ?? []);
                return { columns: out.columns.map((c) => c.name), rows: out.rows() };
              },
              reopen: async () => {
                await disconnect(entry);
                entry = await connect();
              },
              compact: async (table) => {
                await entry.db.compact(table === null ? {} : { tableName: table });
                const integrity = await entry.db.checkIntegrity();
                if (!integrity.ok) {
                  throw new Error(`integrity after compact: ${JSON.stringify(integrity.issues)}`);
                }
              },
            };
          },
          close: async () => {
            for (const entry of [...clients]) await disconnect(entry);
          },
        });
        expect(result.interactions).toBe(plan.interactions.length);
        reach.recordHistory(result.reached);
        await owner.core.harness.space.audit();
      } finally {
        for (const entry of [...clients]) await disconnect(entry);
        await owner.close();
      }
    },
    60_000,
  );
});
