/**
 * Wave 6 Lane 2 resiliency & correctness suite:
 * 1. P0 `NUMERIC > 2^53` DELETE / UPDATE / RETURNING / INSERT ... SELECT on flushed groups,
 *    plus indexed `NUMERIC(20,2)`, `NUMERIC(38,6)` 128-bit coefficients, and decimal specials.
 * 2. Logical index integrity verification in `checkIntegrity()` and online `reindex()`
 *    self-healing (missing entries, orphan entries, catalog-invalid secondary indexes, reopen
 *    durability, atomicity/rollback, and governor memory return).
 * 3. Shared leaf error module (`storage-errors.ts`) single class identity & wire round-trip.
 * 4. Reviewed public `DEFAULT_MEMORY_LIMIT_BYTES` (256 MiB) in `openOwner` and
 *    `startNativeOwnerHost`.
 */
import { describe, expect, it, vi } from "vitest";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import { MemoryAdmissionError } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import {
  LegacyDataError as OwnerLegacyDataError,
  SpaceFailedError as OwnerSpaceFailedError,
  SpillQuotaError as OwnerSpillQuotaError,
  StoreCorruptionError as OwnerStoreCorruptionError,
  StoreQuotaError as OwnerStoreQuotaError,
  fromWireError,
  ownerErrorRegistry,
  toWireError,
} from "../owner/errors.js";
import type { OwnerHostStatus } from "../owner/host.js";
import {
  DEFAULT_MEMORY_LIMIT_BYTES,
  openOwner,
  startNativeOwnerHost,
} from "../owner/native-boot.js";
import { SpillQuotaError as SpillContractSpillQuotaError } from "../spill/contract.js";
import {
  LegacyDataError as LeafLegacyDataError,
  SpaceFailedError as LeafSpaceFailedError,
  SpillQuotaError as LeafSpillQuotaError,
  StoreCorruptionError as LeafStoreCorruptionError,
  StoreQuotaError as LeafStoreQuotaError,
} from "../storage-errors.js";
import {
  SpillQuotaError as StorageContractSpillQuotaError,
  StoreCorruptionError as StorageContractStoreCorruptionError,
  StoreQuotaError as StorageContractStoreQuotaError,
} from "../storage/contract.js";
import {
  ReadDeniedError,
  SpaceFailedError as ExtentsSpaceFailedError,
} from "../storage/extents.js";
import { LegacyDataError as StorageLegacyDataError } from "../storage/legacy-data.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { allocateData, dataBytes } from "../vector/vector.js";
import { FakeLockRegistry } from "./fake-locks.js";
import { publicOwner } from "./public-owner.test.fixture.js";

describe("P0 NUMERIC > 2^53 DELETE/UPDATE/RETURNING on flushed groups", () => {
  it("allocateData honors int64Representation for decimal layout with matching dataBytes", () => {
    const type = { kind: "decimal" as const, precision: 20, scale: 2 };
    const safeData = allocateData(type, 16, 0, "safe");
    const int64Data = allocateData(type, 16, 0, "int64");
    expect(safeData.layout).toBe("decimal");
    expect(int64Data.layout).toBe("decimal");
    if (safeData.layout !== "decimal" || int64Data.layout !== "decimal")
      throw new Error("Expected decimal layout");
    expect(safeData.coefficients.repr).toBe("safe");
    expect(int64Data.coefficients.repr).toBe("int64");
    if (safeData.coefficients.repr !== "safe" || int64Data.coefficients.repr !== "int64")
      throw new Error("Expected safe and int64 coefficient tiers");
    expect(safeData.coefficients.values).toBeInstanceOf(Float64Array);
    expect(int64Data.coefficients.values).toBeInstanceOf(BigInt64Array);
    expect(int64Data.coefficients.values.byteLength).toBe(dataBytes(type, 16));
    expect(safeData.coefficients.values.byteLength).toBe(dataBytes(type, 16));

    const unconstrained = { kind: "decimal" as const, precision: null, scale: null };
    const freeInt64 = allocateData(unconstrained, 16, 0, "int64");
    expect(freeInt64.layout).toBe("decimal");
    if (freeInt64.layout !== "decimal" || freeInt64.coefficients.repr !== "int64")
      throw new Error("Expected int64 decimal layout");
    expect(freeInt64.scales).toBeInstanceOf(Uint16Array);
    expect(freeInt64.coefficients.values.byteLength + (freeInt64.scales?.byteLength ?? 0)).toBe(
      dataBytes(unconstrained, 16),
    );
  });

  it("handles DELETE, UPDATE, RETURNING, INSERT...SELECT, and indexed lookup on 40,000+ flushed NUMERIC(20,2) > 2^53 rows", async () => {
    const owner = await publicOwner({ memtableRows: 4096, capBytes: 128 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, n NUMERIC(20,2))");
      await client.execute("CREATE INDEX idx_t_n ON t (n)");

      const POS = "9999999999999999.99"; // coeff = 999999999999999999 > 2^53
      const NEG = "-9999999999999999.98"; // coeff = -999999999999999998 < -2^53
      const TOTAL = 40_000;
      const BATCH = 4_000;
      for (let start = 0; start < TOTAL; start += BATCH) {
        const end = start + BATCH - 1;
        await client.execute(
          `INSERT INTO t
           SELECT i,
                  CASE
                    WHEN i % 5000 = 0 THEN NULL
                    WHEN i % 2 = 0 THEN $1::numeric(20,2)
                    ELSE $2::numeric(20,2)
                  END
           FROM generate_series(${String(start)}, ${String(end)}) AS g(i)`,
          [POS, NEG],
        );
      }
      // Flush all memtables into durable column groups (10+ flushed groups at 4096 rows/memtable).
      await owner.core.harness.path.quiesce();
      expect(owner.core.harness.path.maintenance.flushes).toBeGreaterThanOrEqual(8);

      // Exact P0 repro: DELETE over flushed NUMERIC > 2^53 rows with RETURNING.
      const deleted = await client.execute<{ id: number; n: string | null }>(
        "DELETE FROM t WHERE id % 1000 = 7 RETURNING id, n",
      );
      const deletedRows = deleted.rows();
      expect(deletedRows).toHaveLength(40);
      for (const row of deletedRows) {
        expect(row.id % 1000).toBe(7);
        // Odd id -> NEG
        expect(row.n).toBe(NEG);
      }

      // Also delete even IDs (POS) and NULL rows from flushed groups.
      const deletedEven = await client.execute<{ id: number; n: string | null }>(
        "DELETE FROM t WHERE id % 1000 = 0 RETURNING id, n",
      );
      const deletedEvenRows = deletedEven.rows();
      expect(deletedEvenRows).toHaveLength(40);
      for (const row of deletedEvenRows) {
        expect(row.n).toBe(row.id % 5000 === 0 ? null : POS);
      }

      // UPDATE flushed NUMERIC > 2^53 rows with RETURNING.
      const UPDATED = "8888888888888888.88";
      const updated = await client.execute<{ id: number; n: string | null }>(
        "UPDATE t SET n = $1 WHERE id % 1000 = 8 RETURNING id, n",
        [UPDATED],
      );
      const updatedRows = updated.rows();
      expect(updatedRows).toHaveLength(40);
      for (const row of updatedRows) {
        expect(row.id % 1000).toBe(8);
        expect(row.n).toBe(UPDATED);
      }

      // Indexed lookup on the updated > 2^53 NUMERIC value.
      const found = await client.query<{ id: number; n: string }>(
        "SELECT id, n FROM t WHERE n = $1 ORDER BY id",
        [UPDATED],
      );
      const foundRows = found.rows();
      expect(foundRows).toHaveLength(40);
      expect(foundRows[0]).toEqual({ id: 8, n: UPDATED });
      expect(foundRows[39]).toEqual({ id: 39_008, n: UPDATED });

      // INSERT ... SELECT copying flushed NUMERIC > 2^53 rows into another table.
      await client.execute("CREATE TABLE t_copy (id INTEGER PRIMARY KEY, n NUMERIC(20,2))");
      await client.execute("INSERT INTO t_copy SELECT id, n FROM t WHERE id < 20");
      const copied = await client.query<{ id: number; n: string | null }>(
        "SELECT id, n FROM t_copy ORDER BY id",
      );
      const copiedRows = copied.rows();
      // 0 and 7 were deleted, 8 was updated; remaining 18 rows in [1..19] excluding 7.
      expect(copiedRows).toHaveLength(18);
      expect(copiedRows.find((r) => r.id === 1)?.n).toBe(NEG);
      expect(copiedRows.find((r) => r.id === 2)?.n).toBe(POS);
      expect(copiedRows.find((r) => r.id === 8)?.n).toBe(UPDATED);

      // Total remaining rows: 40,000 - 40 - 40 = 39,920.
      const remaining = await client.query<{ c: number }>("SELECT count(*) AS c FROM t");
      expect(remaining.rows()[0]?.c).toBe(39_920);

      // Logical + physical integrity must pass across every flushed group and index.
      const integrity = await client.checkIntegrity();
      expect(integrity.ok).toBe(true);
      expect(integrity.corruptIndexes).toEqual([]);
      expect(integrity.invalidIndexes).toEqual([]);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  }, 60_000);

  it("handles DELETE/UPDATE/RETURNING on flushed NUMERIC(38,6) int128 and decimal specials (NaN/Infinity)", async () => {
    const owner = await publicOwner({ memtableRows: 64, capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute(
        "CREATE TABLE wide_dec (id INTEGER PRIMARY KEY, w NUMERIC(38,6), s NUMERIC)",
      );
      await client.execute("CREATE INDEX idx_wide_w ON wide_dec (w)");
      await client.execute("CREATE INDEX idx_wide_s ON wide_dec (s)");

      const BIG_POS = "12345678901234567890123456.123456"; // > 2^63 - 1 (int128 tier)
      const BIG_NEG = "-98765432109876543210987654.654321";
      for (let start = 1; start <= 256; start += 64) {
        const end = start + 63;
        await client.execute(
          `INSERT INTO wide_dec
           SELECT i,
                  CASE
                    WHEN i % 10 = 0 THEN NULL
                    WHEN i % 2 = 0 THEN $1::numeric(38,6)
                    ELSE $2::numeric(38,6)
                  END,
                  CASE
                    WHEN i % 12 = 0 THEN 'NaN'::numeric
                    WHEN i % 12 = 4 THEN 'Infinity'::numeric
                    WHEN i % 12 = 8 THEN '-Infinity'::numeric
                    WHEN i % 5 = 0 THEN NULL
                    ELSE '99999999999999999.99'::numeric
                  END
           FROM generate_series(${String(start)}, ${String(end)}) AS g(i)`,
          [BIG_POS, BIG_NEG],
        );
      }
      await owner.core.harness.path.quiesce();
      expect(owner.core.harness.path.maintenance.flushes).toBeGreaterThanOrEqual(2);

      // DELETE rows spanning int128, specials (NaN/Infinity/-Infinity), and NULL from flushed groups.
      const del = await client.execute<{ id: number; w: string | null; s: string | null }>(
        "DELETE FROM wide_dec WHERE id IN (1, 4, 8, 10, 12, 100) RETURNING id, w, s",
      );
      const byId = new Map(del.rows().map((r) => [r.id, r]));
      expect(byId.get(1)).toEqual({ id: 1, w: BIG_NEG, s: "99999999999999999.99" });
      expect(byId.get(4)).toEqual({ id: 4, w: BIG_POS, s: "Infinity" });
      expect(byId.get(8)).toEqual({ id: 8, w: BIG_POS, s: "-Infinity" });
      expect(byId.get(10)).toEqual({ id: 10, w: null, s: null });
      expect(byId.get(12)).toEqual({ id: 12, w: BIG_POS, s: "NaN" });
      expect(byId.get(100)).toEqual({ id: 100, w: null, s: "Infinity" });

      // UPDATE flushed int128 + special rows.
      const NEW_BIG = "22222222222222222222222222.500000";
      const upd = await client.execute<{ id: number; w: string; s: string }>(
        "UPDATE wide_dec SET w = $1, s = 'NaN' WHERE id IN (2, 3) RETURNING id, w, s",
        [NEW_BIG],
      );
      const updRows = upd.rows();
      expect(updRows).toHaveLength(2);
      for (const r of updRows) {
        expect(r.w).toBe(NEW_BIG);
        expect(r.s).toBe("NaN");
      }

      const integrity = await client.checkIntegrity();
      expect(integrity.ok).toBe(true);
      expect(integrity.corruptIndexes).toEqual([]);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  }, 30_000);
});

describe("logical index integrity verification and online reindex() self-healing", () => {
  it("detects missing and orphan secondary index entries via checkIntegrity() and heals them with reindex()", async () => {
    const owner = await publicOwner({ memtableRows: 64, capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, tag TEXT)");
      await client.execute("CREATE INDEX idx_users_email ON users (email)");
      await client.execute("CREATE INDEX idx_users_tag ON users (tag)");
      await client.execute(
        "INSERT INTO users VALUES (1, 'a@example.com', 'vip'), (2, 'b@example.com', NULL), (3, 'c@example.com', 'vip')",
      );

      // Healthy baseline: both verifyIndexes=true (default) and verifyIndexes=false report ok.
      const healthy = await client.checkIntegrity();
      expect(healthy.ok).toBe(true);
      expect(healthy.corruptIndexes).toEqual([]);
      expect(healthy.invalidIndexes).toEqual([]);
      expect(healthy.checkedTables).toBe(1);
      expect(healthy.checkedIndexes).toBe(3);

      // Inject a missing entry in idx_users_email (add a tombstone for live row 1's key) AND an
      // orphan entry in idx_users_tag (add a bogus key pointing to row 1).
      const path = owner.core.harness.path;
      const snap = path.pin({ label: "inject-drift" });
      try {
        const def = snap.catalog.tableByName("users");
        if (def === undefined) throw new Error("Missing users table");
        const emailIdx = def.indexes.find((i) => i.name === "idx_users_email");
        const tagIdx = def.indexes.find((i) => i.name === "idx_users_tag");
        if (emailIdx === undefined || tagIdx === undefined) throw new Error("Missing indexes");
        const tableSnap = snap.internalTable(def.id);
        const liveMemtable = tableSnap.tableView.memtables.at(-1);
        if (liveMemtable === undefined) throw new Error("Expected live memtable");

        const emailDelta = liveMemtable.deltas.get(emailIdx.id);
        const tagDelta = liveMemtable.deltas.get(tagIdx.id);
        if (emailDelta === undefined || tagDelta === undefined)
          throw new Error("Expected key deltas");

        // Hide the first stored key in idx_users_email via a tombstone (creates missingEntries = 1).
        const firstHead = emailDelta.head(0);
        const firstKey = emailDelta.keyBytes(0).slice();
        const firstRowId = emailDelta.rowId(firstHead);
        emailDelta.add(firstKey, 0, firstKey.length, firstRowId, path.appliedLsn, true);

        // Add a bogus orphan entry to idx_users_tag (creates orphanEntries = 1).
        const ghostTagKey = encodeEqualityKey([
          { type: { kind: "text" }, value: new TextEncoder().encode("ghost-orphan") },
        ]);
        tagDelta.add(ghostTagKey, 0, ghostTagKey.length, firstRowId, path.appliedLsn, false);
      } finally {
        snap.release();
      }

      // With verifyIndexes: false, physical audit + catalog flags alone do not catch logical drift.
      const shallow = await client.checkIntegrity({ verifyIndexes: false });
      expect(shallow.ok).toBe(true);
      expect(shallow.corruptIndexes).toEqual([]);

      // Default checkIntegrity() detects BOTH missing and orphan logical mismatches!
      const drifted = await client.checkIntegrity();
      expect(drifted.ok).toBe(false);
      expect(drifted.storageOk).toBe(true);
      expect(drifted.invalidIndexes).toEqual([]);
      expect(drifted.corruptIndexes).toHaveLength(2);
      expect(drifted.corruptIndexes).toEqual(
        expect.arrayContaining([
          expect.objectContaining({
            table: "users",
            index: "idx_users_email",
            missingEntries: 1,
            orphanEntries: 0,
          }),
          expect.objectContaining({
            table: "users",
            index: "idx_users_tag",
            missingEntries: 0,
            orphanEntries: 1,
          }),
        ]),
      );
      expect(drifted.issues.some((m) => m.includes("idx_users_email"))).toBe(true);
      expect(drifted.issues.some((m) => m.includes("idx_users_tag"))).toBe(true);

      // Heal idx_users_email alone first; idx_users_tag should still report drift.
      const partialHeal = await client.reindex("users", "idx_users_email");
      expect(partialHeal.rebuilt).toHaveLength(1);
      expect(partialHeal.rebuilt[0]).toMatchObject({ table: "users", index: "idx_users_email" });
      expect(partialHeal.stillInvalid).toEqual([]);

      const afterPartial = await client.checkIntegrity();
      expect(afterPartial.ok).toBe(false);
      expect(afterPartial.corruptIndexes).toHaveLength(1);
      expect(afterPartial.corruptIndexes[0]).toMatchObject({
        table: "users",
        index: "idx_users_tag",
        orphanEntries: 1,
      });

      // Heal the remaining index via table-wide reindex("users").
      const fullHeal = await client.reindex("users");
      expect(fullHeal.rebuilt).toHaveLength(2);
      expect(fullHeal.stillInvalid).toEqual([]);

      const afterFull = await client.checkIntegrity();
      expect(afterFull.ok).toBe(true);
      expect(afterFull.corruptIndexes).toEqual([]);
      expect(afterFull.invalidIndexes).toEqual([]);
      expect(afterFull.issues).toEqual([]);

      // Indexed queries return exact results after online reindex.
      expect(
        (await client.query("SELECT id FROM users WHERE email = 'a@example.com'")).rows(),
      ).toEqual([{ id: 1 }]);
      expect(
        (await client.query("SELECT id FROM users WHERE tag = 'vip' ORDER BY id")).rows(),
      ).toEqual([{ id: 1 }, { id: 3 }]);
      expect(
        (await client.query("SELECT id FROM users WHERE tag = 'ghost-orphan'")).rows(),
      ).toEqual([]);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  });

  it("heals a catalog-invalid secondary index online via reindex() and survives close + reopen", async () => {
    const owner = await publicOwner({ memtableRows: 64, capBytes: 64 << 20 });
    const core = owner.core;
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)");
      await client.execute("CREATE INDEX idx_docs_body ON docs (body)");
      await client.execute("INSERT INTO docs VALUES (1, 'alpha'), (2, 'beta')");
      // Trigger invalidation with an oversized non-unique scalar key (> 8 KiB).
      await client.execute("INSERT INTO docs VALUES (3, $1)", ["x".repeat(20_000)]);
      await core.harness.path.quiesce();

      const before = await client.checkIntegrity();
      expect(before.ok).toBe(false);
      expect(before.invalidIndexes).toHaveLength(1);
      expect(before.invalidIndexes[0]).toMatchObject({ table: "docs", index: "idx_docs_body" });

      // Reindexing while the oversized row still exists reports it as stillInvalid honestly.
      const stillBroken = await client.reindex("docs", "idx_docs_body");
      expect(stillBroken.rebuilt).toEqual([]);
      expect(stillBroken.stillInvalid).toHaveLength(1);
      expect(stillBroken.stillInvalid[0]).toMatchObject({ table: "docs", index: "idx_docs_body" });
      expect((await client.checkIntegrity()).ok).toBe(false);

      // Remove the offending row, then reindex online -> clears index.invalid cleanly!
      await client.execute("DELETE FROM docs WHERE id = 3");
      const healed = await client.reindex("docs", "idx_docs_body");
      expect(healed.rebuilt).toHaveLength(1);
      expect(healed.rebuilt[0]).toMatchObject({ table: "docs", index: "idx_docs_body" });
      expect(healed.stillInvalid).toEqual([]);

      const after = await client.checkIntegrity();
      expect(after.ok).toBe(true);
      expect(after.invalidIndexes).toEqual([]);
      expect(after.corruptIndexes).toEqual([]);
      expect((await client.query("SELECT id FROM docs WHERE body = 'alpha'")).rows()).toEqual([
        { id: 1 },
      ]);
    } finally {
      await client.close();
      await owner.close();
      expect(core.harness.governor.usedBytes).toBe(0);
    }

    // Reopen the same store (WAL replay + fresh owner): healed index must stay valid & exact!
    const reopened = await publicOwner({ core, capBytes: 64 << 20 });
    const reopenedClient = new MinnowDatabaseClient(reopened.client, { ready: Promise.resolve() });
    try {
      const check = await reopenedClient.checkIntegrity();
      expect(check.ok).toBe(true);
      expect(check.invalidIndexes).toEqual([]);
      expect(check.corruptIndexes).toEqual([]);
      expect(
        (await reopenedClient.query("SELECT id FROM docs WHERE body = 'beta'")).rows(),
      ).toEqual([{ id: 2 }]);
    } finally {
      await reopenedClient.close();
      await reopened.close();
      expect(reopened.core.harness.governor.usedBytes).toBe(0);
    }
  });

  it("validates reindex arguments, refuses constraint-owned indexes, and honors AbortSignal without leaking memory", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
      await client.execute("INSERT INTO items VALUES (1, 'one')");

      // indexName without tableName -> TypeError.
      await expect(client.reindex(undefined, "idx")).rejects.toThrow(TypeError);
      // Missing table -> error.
      await expect(client.reindex("no_such_table")).rejects.toThrow(/does not exist/u);
      // Missing index -> error.
      await expect(client.reindex("items", "no_such_index")).rejects.toThrow(/does not exist/u);
      // Primary key constraint index -> refused (2BP01) without mutating state.
      const pkName = owner.core.harness.path.catalog
        .tableByName("items")
        ?.indexes.find((i) => i.role === "primary")?.name;
      if (pkName === undefined) throw new Error("Expected primary key index");
      await expect(client.reindex("items", pkName)).rejects.toThrow(/constraint or foreign key/u);

      // Database-wide reindex() skips constraint-owned indexes cleanly when no secondary index exists.
      expect(await client.reindex()).toEqual({
        rebuilt: [],
        stillInvalid: [],
        changedTableIds: [],
      });

      // Aborted signal is honored cleanly.
      const aborted = new AbortController();
      aborted.abort(new Error("cancelled-check"));
      await expect(client.checkIntegrity({ signal: aborted.signal })).rejects.toThrow(
        "cancelled-check",
      );
      await expect(
        client.reindex(undefined, undefined, { signal: aborted.signal }),
      ).rejects.toThrow("cancelled-check");
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  });

  it("verifies a 60,000-row 2-value low-cardinality index in O(N) bounded governed memory", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20, memtableRows: 4096 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE low_card (id INT PRIMARY KEY, parity INT NOT NULL)");
      await client.execute("CREATE INDEX idx_parity ON low_card (parity)");
      const total = 60_000;
      for (let from = 1; from <= total; from += 4000) {
        const count = Math.min(4000, total - from + 1);
        const batchRows = Array.from({ length: count }, (_, k) => ({
          id: from + k,
          parity: (from + k) % 2,
        }));
        await owner.core.writeBatch("insertBatch", "low_card", batchRows);
      }
      await owner.core.harness.path.recycleLog();
      await owner.core.harness.path.quiesce();

      const report = await client.checkIntegrity();
      expect(report.ok).toBe(true);
      expect(report.corruptIndexes).toEqual([]);
      expect(report.invalidIndexes).toEqual([]);
      expect(report.checkedIndexes).toBe(2);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  }, 60_000);

  it("finds a sound index of every key type sound, sorted in memory and in pieces", async () => {
    // Each type's key, encoded again from its row, must be the index's, byte for byte.
    const keys: Record<string, string> = {
      BOOLEAN: "g % 2 = 0",
      SMALLINT: "(g % 500 - 250)::smallint",
      INT: "(g::bigint * 7919 % 100003 - 50000)::int",
      BIGINT: "g::bigint * 7919 % 100003 * 90000000000 - 4000000000000000",
      REAL: "CASE g % 5 WHEN 0 THEN 'NaN' WHEN 1 THEN '-0' WHEN 2 THEN '-Infinity' ELSE (g % 97 / 7.0)::text END::real",
      "DOUBLE PRECISION":
        "CASE g % 5 WHEN 0 THEN 'NaN' WHEN 1 THEN '-0' WHEN 2 THEN '0' ELSE (g % 997 / -7.0)::text END::double precision",
      "NUMERIC(38,6)": "(g % 997)::numeric * 12345678901234567890.123456",
      NUMERIC:
        "CASE g % 4 WHEN 0 THEN 'NaN' WHEN 1 THEN '1.50' WHEN 2 THEN '1.5' ELSE g::text END::numeric",
      TEXT: "CASE g % 3 WHEN 0 THEN '' ELSE repeat(md5(g::text), g % 9) END",
      "VARCHAR(40)": "md5((g % 700)::text)",
      TIME: "TIME '01:00' + (g % 600) * INTERVAL '1 minute'",
      INTERVAL: "(g * 37 % 900) * INTERVAL '1 hour'",
      UUID: "md5(g::text)::uuid",
      DATE: "DATE '2000-01-01' + (g * 37 % 9000)",
      TIMESTAMP: "TIMESTAMP '1969-12-31' + (g * 37 % 9000) * INTERVAL '1 minute'",
      TIMESTAMPTZ: "TIMESTAMPTZ '1969-12-31 00:00:00Z' + (g * 37 % 9000) * INTERVAL '1 minute'",
      mood: "(ARRAY['sad', 'ok', 'glad'])[g % 3 + 1]::mood",
    };
    const columns = Object.keys(keys).map((type, k) => `k${String(k)} ${type}`);
    const values = Object.values(keys).map(
      (key) => `CASE WHEN g % 11 = 0 THEN NULL ELSE ${key} END`,
    );
    const owner = await publicOwner({ capBytes: 64 << 20, memtableRows: 1024 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'glad')");
      await client.execute(`CREATE TABLE every (id INT PRIMARY KEY, ${columns.join(", ")})`);
      for (const [k] of columns.entries())
        await client.execute(`CREATE INDEX every_${String(k)} ON every (k${String(k)})`);
      await client.execute("CREATE INDEX every_two ON every (k0, k7, k8)");
      await client.execute(
        `INSERT INTO every SELECT g, ${values.join(", ")} FROM generate_series(1, 2500) s(g)`,
      );
      await client.execute("DELETE FROM every WHERE id % 7 = 0");
      const { path } = owner.core.harness;
      const beginWrite = vi.spyOn(owner.core.harness.space, "beginWrite");
      for (const pieceBytes of [32 << 20, 4096]) {
        const bound = vi.spyOn(path, "indexBuildBytes", "get").mockReturnValue(pieceBytes);
        beginWrite.mockClear();
        const report = await client.checkIntegrity();
        expect(report.issues).toEqual([]);
        expect(report.checkedIndexes).toBe(columns.length + 2);
        const pieces = beginWrite.mock.calls.filter(([label]) => label.startsWith("index build"));
        expect(pieces.length > columns.length).toBe(pieceBytes === 4096);
        bound.mockRestore();
      }
      beginWrite.mockRestore();
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  }, 60_000);

  it("classifies a checkIntegrity() whose storage audit is refused memory as out of memory", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE oom_a (id INT PRIMARY KEY)");
      await client.execute("INSERT INTO oom_a VALUES (1), (2), (3)");
      const gov = owner.core.harness.governor;
      const query = await gov.admit({ label: "test query", minimumBytes: 0, spillable: true });
      for (let step = gov.capBytes; step >= 1; step = Math.floor(step / 2))
        while (query.tryGrow(step));
      const signal = AbortSignal.timeout(10_000);
      const error = await owner.core.harness.path
        .checkIntegrity({ signal })
        .catch((reason: unknown) => reason);
      expect(error).toMatchObject({ name: "ParseBudgetError", sqlState: "53200" });
      expect(classifyError(error)).toMatchObject({ kind: "transient", retryable: true });
      query.close();
      expect((await client.checkIntegrity()).ok).toBe(true);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  });

  it("rethrows MemoryAdmissionError during checkIntegrity() instead of reporting indexes as corrupt", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE oom_t (id INT PRIMARY KEY, v INT)");
      await client.execute("CREATE INDEX idx_oom_v ON oom_t (v)");
      await client.execute("INSERT INTO oom_t VALUES (1, 10), (2, 20)");

      const gov = owner.core.harness.governor;
      const origAdmitGroup = gov.admitGroup.bind(gov);
      const spy = vi.spyOn(gov, "admitGroup").mockImplementation(async (req) => {
        if (req.label === "checkIntegrity index scan") {
          throw new MemoryAdmissionError(req.label, req.grants[0]?.minimumBytes ?? 0, 0);
        }
        return origAdmitGroup(req);
      });
      try {
        await expect(owner.core.harness.path.checkIntegrity()).rejects.toThrow(
          MemoryAdmissionError,
        );
      } finally {
        spy.mockRestore();
      }
      // After memory pressure clears, checkIntegrity() succeeds cleanly.
      const report = await client.checkIntegrity();
      expect(report.ok).toBe(true);
      expect(report.corruptIndexes).toEqual([]);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  });

  it("retries KeyBatch 4 KiB refusal via makeRoom and never leaks cursorGrant or misreports healthy indexes corrupt", async () => {
    const owner = await publicOwner({ capBytes: 64 << 20 });
    const client = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await client.execute("CREATE TABLE kb_t (id INT PRIMARY KEY, v TEXT)");
      await client.execute("CREATE INDEX idx_kb_v ON kb_t (v)");
      await client.execute("INSERT INTO kb_t VALUES (1, 'a'), (2, 'b'), (3, 'c')");

      const gov = owner.core.harness.governor;
      const origAdmitGroup = gov.admitGroup.bind(gov);

      // Case 1: first 4096-byte allocation on the rows' grant fails once -> makeRoom retries cleanly -> ok: true, 0 leak.
      let refusedOnce = false;
      const spyRetry = vi.spyOn(gov, "admitGroup").mockImplementation(async (req) => {
        const grants = await origAdmitGroup(req);
        for (const grant of grants.filter(({ label }) => label === "checkIntegrity rows")) {
          const origAllocate = grant.allocate.bind(grant);
          vi.spyOn(grant, "allocate").mockImplementation((bytes) => {
            if (!refusedOnce && bytes === 4096) {
              refusedOnce = true;
              return false;
            }
            return origAllocate(bytes);
          });
        }
        return grants;
      });
      try {
        const report = await owner.core.harness.path.checkIntegrity();
        expect(refusedOnce).toBe(true);
        expect(report.ok).toBe(true);
        expect(report.corruptIndexes).toEqual([]);
        expect(report.issues).toEqual([]);
      } finally {
        spyRetry.mockRestore();
      }

      // Case 2: KeyBatch 4096-byte allocation stays refused and makeRoom returns false ->
      // rethrows ReadDeniedError (not corrupt) and closes cursorGrant so usedBytes returns to 0.
      const spyExhausted = vi.spyOn(gov, "admitGroup").mockImplementation(async (req) => {
        const grants = await origAdmitGroup(req);
        for (const grant of grants.filter(({ label }) => label === "checkIntegrity rows")) {
          const origAllocate = grant.allocate.bind(grant);
          vi.spyOn(grant, "allocate").mockImplementation((bytes) =>
            bytes === 4096 ? false : origAllocate(bytes),
          );
          vi.spyOn(grant, "makeRoom").mockResolvedValue(false);
        }
        return grants;
      });
      try {
        await expect(owner.core.harness.path.checkIntegrity()).rejects.toThrow(ReadDeniedError);
      } finally {
        spyExhausted.mockRestore();
      }

      // Subsequent checkIntegrity succeeds cleanly.
      const after = await client.checkIntegrity();
      expect(after.ok).toBe(true);
      expect(after.corruptIndexes).toEqual([]);
    } finally {
      await client.close();
      await owner.close();
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    }
  });
});

describe("shared storage-errors.ts leaf module single class identity", () => {
  it("exports exact identical constructors across leaf, storage, spill, and owner/errors without Symbol.hasInstance shims", () => {
    expect(StorageContractStoreQuotaError).toBe(LeafStoreQuotaError);
    expect(OwnerStoreQuotaError).toBe(LeafStoreQuotaError);

    expect(StorageContractStoreCorruptionError).toBe(LeafStoreCorruptionError);
    expect(OwnerStoreCorruptionError).toBe(LeafStoreCorruptionError);

    expect(ExtentsSpaceFailedError).toBe(LeafSpaceFailedError);
    expect(OwnerSpaceFailedError).toBe(LeafSpaceFailedError);

    expect(SpillContractSpillQuotaError).toBe(LeafSpillQuotaError);
    expect(StorageContractSpillQuotaError).toBe(LeafSpillQuotaError);
    expect(OwnerSpillQuotaError).toBe(LeafSpillQuotaError);

    expect(StorageLegacyDataError).toBe(LeafLegacyDataError);
    expect(OwnerLegacyDataError).toBe(LeafLegacyDataError);

    for (const cls of [
      LeafSpaceFailedError,
      LeafStoreQuotaError,
      LeafSpillQuotaError,
      LeafStoreCorruptionError,
      LeafLegacyDataError,
    ]) {
      expect(Object.hasOwn(cls, Symbol.hasInstance)).toBe(false);
    }
  });

  it("round-trips all 5 storage/spill errors across structuredClone wire serialization with exact instanceof", () => {
    const cause = new LeafStoreQuotaError("disk full");
    const cases = [
      {
        err: new LeafSpaceFailedError(cause),
        cls: OwnerSpaceFailedError,
        code: "MINNOW_SPACE_FAILED",
      },
      {
        err: new LeafStoreQuotaError("quota exceeded"),
        cls: OwnerStoreQuotaError,
        code: "MINNOW_STORE_QUOTA",
      },
      {
        err: new LeafSpillQuotaError("spill full"),
        cls: OwnerSpillQuotaError,
        code: "MINNOW_SPILL_QUOTA",
      },
      {
        err: new LeafStoreCorruptionError("bad checksum"),
        cls: OwnerStoreCorruptionError,
        code: "MINNOW_STORE_CORRUPT",
      },
      {
        err: new LeafLegacyDataError("opfs", "legacy-db"),
        cls: OwnerLegacyDataError,
        code: "MINNOW_LEGACY_DATA",
      },
    ] as const;

    for (const { err, cls, code } of cases) {
      const rehydrated = fromWireError(structuredClone(toWireError(err)), ownerErrorRegistry);
      expect(rehydrated).toBeInstanceOf(cls);
      expect((rehydrated as { code?: string }).code).toBe(code);
      expect(rehydrated.name).toBe(err.name);
      expect(rehydrated.message).toBe(err.message);
    }

    const legacy = fromWireError(
      structuredClone(toWireError(new LeafLegacyDataError("indexeddb", "v0-store"))),
      ownerErrorRegistry,
    ) as OwnerLegacyDataError;
    expect(legacy).toBeInstanceOf(StorageLegacyDataError);
    expect(legacy.store).toBe("indexeddb");
    expect(legacy.location).toBe("v0-store");
  });
});

describe("B4b DEFAULT_MEMORY_LIMIT_BYTES in native-boot", () => {
  it("defaults openOwner memoryLimitBytes to DEFAULT_MEMORY_LIMIT_BYTES (256 MiB) when omitted", async () => {
    expect(DEFAULT_MEMORY_LIMIT_BYTES).toBe(256 * 1024 * 1024);
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend });
    const channel = new MessageChannel();
    const raw = new ProtocolClient();
    owner.accept(channel.port2);
    await raw.connect(channel.port1);
    const client = new MinnowDatabaseClient(raw, { ready: Promise.resolve() });
    try {
      expect(owner.governor.capBytes).toBe(DEFAULT_MEMORY_LIMIT_BYTES);
      await client.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await client.execute("INSERT INTO t VALUES (42)");
      expect((await client.query("SELECT id FROM t")).tuples()).toEqual([[42]]);
    } finally {
      await client.close();
      await owner.close();
      channel.port1.close();
      channel.port2.close();
      expect(owner.governor.usedBytes).toBe(0);
    }
  });

  it("strictly rejects null, zero, negative, non-integer, NaN, Infinity, and non-number memoryLimitBytes before acquire()", async () => {
    const invalidValues: unknown[] = [null, 0, -1, 1.5, NaN, Infinity, -Infinity, "128", {}];
    for (const value of invalidValues) {
      const backend = new MemoryBackend();
      const acquire = vi.spyOn(backend, "acquire");
      try {
        await expect(openOwner({ backend, memoryLimitBytes: value as number })).rejects.toThrow(
          /memoryLimitBytes/u,
        );
        expect(acquire).not.toHaveBeenCalled();
      } finally {
        acquire.mockRestore();
      }
    }
  });

  it("defaults startNativeOwnerHost memoryLimitBytes to DEFAULT_MEMORY_LIMIT_BYTES and rejects invalid settings before acquire()", async () => {
    const registry = new FakeLockRegistry();
    const backend = new MemoryBackend();
    const statuses: OwnerHostStatus[] = [];
    const clientChannel = new MessageChannel();
    const host = await startNativeOwnerHost(
      {
        t: "minnow:host",
        database: "default-mem-host",
        build: "test",
        settings: {},
        clientPort: clientChannel.port2,
        brokerPort: null,
      },
      () => backend,
      {},
      {
        locks: registry.context(),
        post: (status) => statuses.push(status),
      },
    );
    const raw = new ProtocolClient();
    await raw.connect(clientChannel.port1);
    const client = new MinnowDatabaseClient(raw, { ready: Promise.resolve() });
    try {
      const mem = await client.memoryStats();
      expect(mem.capBytes).toBe(DEFAULT_MEMORY_LIMIT_BYTES);
      expect((await client.query("SELECT 7 AS v")).rows()).toEqual([{ v: 7 }]);
    } finally {
      await client.close();
      await host.stop("closing", true);
      clientChannel.port1.close();
      clientChannel.port2.close();
    }

    // Invalid values in init.settings are refused before backendFor / acquire.
    for (const bad of [null, 0, -100, 1.5, NaN, Infinity] as unknown[]) {
      const backendFor = vi.fn(() => new MemoryBackend());
      const ch = new MessageChannel();
      try {
        await expect(
          startNativeOwnerHost(
            {
              t: "minnow:host",
              database: "bad-mem-host",
              build: "test",
              settings: { memoryLimitBytes: bad },
              clientPort: ch.port2,
              brokerPort: null,
            },
            backendFor,
            {},
            { locks: registry.context(), post: () => undefined },
          ),
        ).rejects.toThrow(/memoryLimitBytes/u);
        expect(backendFor).not.toHaveBeenCalled();
      } finally {
        ch.port1.close();
        ch.port2.close();
      }
    }
  });
});
