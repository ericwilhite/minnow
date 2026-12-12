/** Wave 8 Lane 1: End-to-end 1.0 MinnowDatabaseClient & native-boot wiring for
 * SnapshotApi (exportSnapshot, exportSnapshotStream, importSnapshot, importSnapshotStream),
 * readSnapshotSummary, migrate() over the wire, and storageStats().
 */
import { describe, expect, it } from "vitest";
import { column, schema, table, view } from "../../engine/schema.js";
import { ftsDef } from "../access/fts-def.js";
import { DURABLE_CODECS } from "../durable-format.js";
import {
  LegacySnapshotError,
  SnapshotFormatError,
  readSnapshotSummary,
} from "../format/snapshot.js";
import type { CatalogOwnerEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { ClientClosedError, DatabaseReplacedError } from "../owner/errors.js";
import { openNativeOwner, type NativeOwner } from "../owner/native-boot.js";
import { readSnapshotSummary as readSnapshotSummaryFromApi } from "../owner/snapshot-api.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import type { WritePathImpl } from "../write/engine.js";
import { autocommit } from "../write/test-support.js";

/** Connects a MinnowDatabaseClient to a live NativeOwner over a real MessageChannel. */
async function connectClient(
  owner: NativeOwner,
  signal?: AbortSignal,
): Promise<{
  readonly client: MinnowDatabaseClient;
  readonly protocol: ProtocolClient;
  close(): Promise<void>;
}> {
  const channel = new MessageChannel();
  const protocol = new ProtocolClient();
  owner.accept(channel.port2);
  await protocol.connect(channel.port1, signal);
  const client = new MinnowDatabaseClient(protocol, {
    ready: Promise.resolve(),
    status: () => (protocol.connected ? "ready" : "connecting"),
    close: async () => {
      channel.port1.close();
      channel.port2.close();
    },
  });
  return {
    client,
    protocol,
    close: async () => {
      await client.close();
    },
  };
}

function writePathOf(owner: NativeOwner): WritePathImpl {
  return (owner.engine as unknown as { readonly writePath: WritePathImpl }).writePath;
}

describe("Wave 8 Lane 1: MinnowDatabaseClient & native-boot 1.0 wiring", () => {
  describe("SnapshotApi over MinnowDatabase.open (MemoryBackend) and OwnerServer/MessageChannel", () => {
    it("round-trips tables, rows, triggers, CHECK, and FTS via exportSnapshot/importSnapshot and streaming over MemoryBackend and SimBackend", async () => {
      for (const mode of ["memory", "sim"] as const) {
        const sourceBackend =
          mode === "memory" ? new MemoryBackend() : new SimBackend(new SimDisk());
        const targetBackend =
          mode === "memory" ? new MemoryBackend() : new SimBackend(new SimDisk());
        const sourceOwner = await openNativeOwner({
          backend: sourceBackend,
          memoryLimitBytes: 64 << 20,
        });
        const targetOwner = await openNativeOwner({
          backend: targetBackend,
          memoryLimitBytes: 64 << 20,
        });
        try {
          const source = await connectClient(sourceOwner);
          const importer = await connectClient(targetOwner);
          const bystander = await connectClient(targetOwner);
          try {
            // Seed source with tables, CHECK constraints, triggers, and FTS.
            await source.client.execute(
              "CREATE TABLE orders (id INT PRIMARY KEY, qty INT CHECK (qty >= 0), note TEXT)",
            );
            await source.client.execute("CREATE TABLE audit (order_id INT, note TEXT)");
            await source.client.execute(
              "CREATE TRIGGER log_order AFTER INSERT ON orders BEGIN INSERT INTO audit VALUES (NEW.id, NEW.note); END",
            );
            const ordersTable = writePathOf(sourceOwner).catalog.tableByName("orders");
            const noteCol = ordersTable?.columns.find((c) => c.name === "note");
            if (!ordersTable || !noteCol) throw new Error("missing orders.note");
            await autocommit(writePathOf(sourceOwner), (st) =>
              st.changeCatalog({ kind: "createFts", fts: ftsDef(1, ordersTable.id, noteCol.id) }),
            );
            await source.client.execute(
              "INSERT INTO orders VALUES (1, 10, 'alpha widget'), (2, 0, 'beta gadget'), (3, NULL, 'alpha deluxe')",
            );

            // Seed target with different data so replacement is observable.
            await importer.client.execute("CREATE TABLE stale (k INT PRIMARY KEY)");
            await importer.client.execute("INSERT INTO stale VALUES (999)");
            expect((await bystander.client.query("SELECT k FROM stale")).rows()).toEqual([
              { k: 999 },
            ]);

            // Export via exportSnapshot() and verify progress phases + summary.
            const exportPhases: string[] = [];
            const archive = await source.client.exportSnapshot({
              onProgress: (p) => exportPhases.push(p.phase),
            });
            expect(archive.byteLength).toBeGreaterThan(192);
            expect(exportPhases[0]).toBe("reading");
            expect(exportPhases.at(-1)).toBe("done");

            // Export via exportSnapshotStream() produces identical valid snapshot archive.
            const streamChunks: Uint8Array[] = [];
            for await (const chunk of source.client.exportSnapshotStream()) {
              streamChunks.push(chunk);
            }
            const streamedBytes = new Uint8Array(
              streamChunks.reduce((sum, c) => sum + c.byteLength, 0),
            );
            let at = 0;
            for (const c of streamChunks) {
              streamedBytes.set(c, at);
              at += c.byteLength;
            }
            const summary = readSnapshotSummary(archive);
            expect(summary.version).toBe(1);
            expect(summary.id).toMatch(/^[0-9a-f]{32}$/u);
            expect(summary.sourceLsn).toBeGreaterThan(0);
            expect(summary.tableCount).toBe(2);
            expect(summary.rowCount).toBe(6); // 3 orders + 3 audit rows
            expect(summary.byteLength).toBe(archive.byteLength);
            expect(readSnapshotSummaryFromApi(streamedBytes)).toMatchObject({
              version: 1,
              tableCount: 2,
              rowCount: 6,
              byteLength: streamedBytes.byteLength,
            });

            // Import via importSnapshot() on target; bystander MUST get DatabaseReplacedError.
            const importPhases: string[] = [];
            await importer.client.importSnapshot(archive, {
              onProgress: (p) => importPhases.push(p.phase),
            });
            expect(importPhases).toContain("blocks");
            expect(importPhases).toContain("catalog");
            expect(importPhases.at(-1)).toBe("done");

            await expect(bystander.client.query("SELECT 1")).rejects.toBeInstanceOf(
              DatabaseReplacedError,
            );
            await expect(importer.client.query("SELECT 1")).rejects.toBeInstanceOf(
              DatabaseReplacedError,
            );

            // Fresh client connected to the same targetOwner sees imported tables, triggers, CHECK, FTS.
            const fresh = await connectClient(targetOwner);
            try {
              expect(
                (await fresh.client.query("SELECT id, qty, note FROM orders ORDER BY id")).rows(),
              ).toEqual([
                { id: 1, qty: 10, note: "alpha widget" },
                { id: 2, qty: 0, note: "beta gadget" },
                { id: 3, qty: null, note: "alpha deluxe" },
              ]);
              // Triggers did NOT re-fire during import.
              expect(
                (
                  await fresh.client.query("SELECT order_id, note FROM audit ORDER BY order_id")
                ).rows(),
              ).toEqual([
                { order_id: 1, note: "alpha widget" },
                { order_id: 2, note: "beta gadget" },
                { order_id: 3, note: "alpha deluxe" },
              ]);
              // Post-import write enforces CHECK and fires restored trigger.
              await expect(
                fresh.client.execute("INSERT INTO orders VALUES (4, -5, 'bad')"),
              ).rejects.toThrow();
              await fresh.client.execute("INSERT INTO orders VALUES (4, 42, 'alpha new')");
              expect(
                (await fresh.client.query("SELECT order_id FROM audit WHERE order_id = 4")).rows(),
              ).toEqual([{ order_id: 4 }]);
              // Restored FTS index serves MATCH and BM25 queries.
              expect(
                (
                  await fresh.client.query(
                    "SELECT id FROM orders WHERE MATCH(note) AGAINST 'alpha' ORDER BY id",
                  )
                ).rows(),
              ).toEqual([{ id: 1 }, { id: 3 }, { id: 4 }]);
              const ranked = (
                await fresh.client.query(
                  "SELECT id, BM25(note) AGAINST 'alpha' AS score FROM orders WHERE MATCH(note) AGAINST 'alpha' ORDER BY id",
                )
              ).rows();
              expect(ranked).toHaveLength(3);
              expect(Number(ranked[0]?.score)).toBeGreaterThan(0);

              // Now import streamedBytes via importSnapshotStream() in tiny chunks.
              await fresh.client.importSnapshotStream(
                (async function* () {
                  for (let offset = 0; offset < streamedBytes.length; offset += 257) {
                    yield streamedBytes.subarray(offset, offset + 257);
                  }
                })(),
              );
              const afterStream = await connectClient(targetOwner);
              try {
                expect(
                  (await afterStream.client.query("SELECT COUNT(*) AS n FROM orders")).rows(),
                ).toEqual([{ n: 3 }]);
              } finally {
                await afterStream.close();
              }
            } finally {
              await fresh.close();
            }
          } finally {
            await bystander.close();
            await importer.close();
            await source.close();
          }
        } finally {
          await targetOwner.close();
          await sourceOwner.close();
          expect(targetOwner.governor.usedBytes).toBe(0);
          expect(sourceOwner.governor.usedBytes).toBe(0);
        }
      }
    }, 60_000);

    it("supports exportSnapshot and importSnapshot directly via MinnowDatabase.open({ backend: new MemoryBackend() }) and reopen", async () => {
      const sourceDb = await MinnowDatabase.open({ backend: new MemoryBackend() });
      const targetBackend = new MemoryBackend();
      const targetDb = await MinnowDatabase.open({ backend: targetBackend });
      try {
        await sourceDb.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT NOT NULL)");
        await sourceDb.execute("INSERT INTO items VALUES (1, 'one'), (2, 'two')");

        const bytes = await sourceDb.exportSnapshot();
        const summary = readSnapshotSummary(bytes);
        expect(summary).toMatchObject({
          version: 1,
          tableCount: 1,
          rowCount: 2,
          byteLength: bytes.byteLength,
        });

        await targetDb.importSnapshot(bytes);
        await expect(targetDb.query("SELECT 1")).rejects.toBeInstanceOf(DatabaseReplacedError);
      } finally {
        await sourceDb.close();
        await targetDb.close();
      }

      // Reopening the same MemoryBackend sees the imported database.
      const reopened = await MinnowDatabase.open({ backend: targetBackend });
      try {
        expect((await reopened.query("SELECT id, name FROM items ORDER BY id")).rows()).toEqual([
          { id: 1, name: "one" },
          { id: 2, name: "two" },
        ]);
      } finally {
        await reopened.close();
      }
    });

    it("refuses SnapshotApi calls after close and cleans up abandoned exportSnapshotStream on close", async () => {
      const owner = await openNativeOwner({
        backend: new MemoryBackend(),
        memoryLimitBytes: 64 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        await client.execute("CREATE TABLE t (id INT PRIMARY KEY, payload TEXT)");
        await client.execute("INSERT INTO t VALUES (1, 'hello')");

        // Open an export stream, take no chunks (or leave open), then close the client.
        const stream = client.exportSnapshotStream();
        const first = await stream.next();
        expect(first.done).toBe(false);
        await client.close();

        await expect(client.exportSnapshot()).rejects.toBeInstanceOf(ClientClosedError);
        expect(() => client.exportSnapshotStream()).toThrow(ClientClosedError);
        await expect(client.importSnapshot(new Uint8Array([1, 2, 3]))).rejects.toBeInstanceOf(
          ClientClosedError,
        );
        await expect(
          client.importSnapshotStream(
            (async function* () {
              yield new Uint8Array([1]);
            })(),
          ),
        ).rejects.toBeInstanceOf(ClientClosedError);
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });
  });

  describe("readSnapshotSummary validation and refusals", () => {
    it("reads summary of empty and populated snapshots and rejects corrupt, legacy, and truncated inputs", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      let emptyBytes: Uint8Array;
      let populatedBytes: Uint8Array;
      try {
        emptyBytes = await db.exportSnapshot();
        await db.execute("CREATE TABLE a (id INT PRIMARY KEY)");
        await db.execute("CREATE TABLE b (id INT PRIMARY KEY, v TEXT)");
        await db.execute("INSERT INTO a VALUES (1), (2)");
        await db.execute("INSERT INTO b VALUES (10, 'x')");
        populatedBytes = await db.exportSnapshot();
      } finally {
        await db.close();
      }

      const emptySummary = readSnapshotSummary(emptyBytes);
      expect(emptySummary.version).toBe(1);
      expect(emptySummary.id).toMatch(/^[0-9a-f]{32}$/u);
      expect(emptySummary.sourceLsn).toBe(0);
      expect(emptySummary.tableCount).toBe(0);
      expect(emptySummary.rowCount).toBe(0);
      expect(emptySummary.byteLength).toBe(emptyBytes.byteLength);

      const populatedSummary = readSnapshotSummary(populatedBytes);
      expect(populatedSummary.version).toBe(1);
      expect(populatedSummary.id).toMatch(/^[0-9a-f]{32}$/u);
      expect(populatedSummary.id).not.toBe(emptySummary.id);
      expect(populatedSummary.sourceLsn).toBeGreaterThan(0);
      expect(populatedSummary.tableCount).toBe(2);
      expect(populatedSummary.rowCount).toBe(3);
      expect(populatedSummary.byteLength).toBe(populatedBytes.byteLength);

      // Re-export from owner/snapshot-api.ts is the exact same function.
      expect(readSnapshotSummaryFromApi).toBe(readSnapshotSummary);

      // Legacy 0.x prefix (even short) -> LegacySnapshotError.
      const legacy = new Uint8Array(128);
      legacy.set(DURABLE_CODECS.legacySnapshotPrefix, 0);
      expect(() => readSnapshotSummary(legacy)).toThrow(LegacySnapshotError);
      expect(() =>
        readSnapshotSummary(Uint8Array.from(DURABLE_CODECS.legacySnapshotPrefix)),
      ).toThrow(LegacySnapshotError);

      // Truncated inputs -> SnapshotFormatError.
      expect(() => readSnapshotSummary(new Uint8Array(0))).toThrow(SnapshotFormatError);
      expect(() => readSnapshotSummary(populatedBytes.subarray(0, 64))).toThrow(
        SnapshotFormatError,
      );
      expect(() =>
        readSnapshotSummary(populatedBytes.subarray(0, populatedBytes.length - 1)),
      ).toThrow(SnapshotFormatError);
      expect(() =>
        readSnapshotSummary(populatedBytes.subarray(0, populatedBytes.length - 128)),
      ).toThrow(SnapshotFormatError);

      // Trailing garbage byte -> SnapshotFormatError.
      const withTrailing = new Uint8Array(populatedBytes.length + 1);
      withTrailing.set(populatedBytes);
      expect(() => readSnapshotSummary(withTrailing)).toThrow(SnapshotFormatError);

      // Corrupt header CRC -> SnapshotFormatError.
      const corruptHeader = populatedBytes.slice();
      corruptHeader[20] = (corruptHeader[20] ?? 0) ^ 0xff;
      expect(() => readSnapshotSummary(corruptHeader)).toThrow(SnapshotFormatError);

      // Corrupt catalog opening frame -> SnapshotFormatError.
      const corruptCatalogBegin = populatedBytes.slice();
      corruptCatalogBegin[70] = (corruptCatalogBegin[70] ?? 0) ^ 0xff;
      expect(() => readSnapshotSummary(corruptCatalogBegin)).toThrow(SnapshotFormatError);

      // Corrupt PCAT header inside catalogPart -> SnapshotFormatError.
      const corruptCatalogPart = populatedBytes.slice();
      corruptCatalogPart[112 + 40] = (corruptCatalogPart[112 + 40] ?? 0) ^ 0xff;
      expect(() => readSnapshotSummary(corruptCatalogPart)).toThrow(SnapshotFormatError);

      // Corrupt footer byte -> SnapshotFormatError.
      const corruptFooter = populatedBytes.slice();
      corruptFooter[corruptFooter.length - 20] =
        (corruptFooter[corruptFooter.length - 20] ?? 0) ^ 0xff;
      expect(() => readSnapshotSummary(corruptFooter)).toThrow(SnapshotFormatError);
    });
  });

  describe("migrate() across MinnowDatabase.open and OwnerServer/MessageChannel", () => {
    it("creates tables, applies additive alters with Date/function backfills, refuses destructive drops by default, and applies destructive drops with allowDestructive", async () => {
      const owner = await openNativeOwner({
        backend: new SimBackend(new SimDisk()),
        memoryLimitBytes: 64 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        try {
          // 1. Initial schema creation over the wire.
          const v1 = schema([
            table(
              "users",
              {
                id: column.integer(),
                email: column.string(),
                legacyNote: column.string().nullable(),
              },
              { primaryKey: ["id"] },
            ),
          ]);
          const r1 = await client.migrate(v1);
          expect(r1.steps.map((s) => s.kind)).toEqual(["create-table"]);

          // Idempotent repeat migrate is a no-op.
          const r1Again = await client.migrate(v1);
          expect(r1Again.steps).toEqual([]);

          await client.execute(
            "INSERT INTO users (id, email, \"legacyNote\") VALUES (1, 'a@b.c', 'hi')",
          );
          // Also create an unmanaged table via raw SQL to test schemaOwnsDatabase.
          await client.execute("CREATE TABLE extra_sql (id INT PRIMARY KEY)");
          await client.execute("INSERT INTO extra_sql VALUES (7)");

          // 2. Additive alter with Date backfill and function backfill across the wire.
          const createdStamp = new Date("2026-01-15T12:34:56.789Z");
          const v2 = schema([
            table(
              "users",
              {
                id: column.integer(),
                email: column.string(),
                legacyNote: column.string().nullable(),
                role: column.string().backfill(() => "member"),
                createdAt: column.datetime().backfill(createdStamp),
              },
              { primaryKey: ["id"] },
            ),
          ]);
          const r2 = await client.migrate(v2);
          expect(r2.steps.map((s) => s.kind)).toEqual(["add-column", "add-column"]);

          const rows = (
            await client.query('SELECT id, email, role, "createdAt" FROM users ORDER BY id')
          ).rows();
          expect(rows).toHaveLength(1);
          expect(rows[0]).toMatchObject({ id: 1, email: "a@b.c", role: "member" });
          expect(String(rows[0]?.createdAt)).toContain("2026-01-15");

          // 3. Destructive column drop is refused without allowDestructive: true (SQLSTATE 0A000).
          const v3 = schema([
            table(
              "users",
              {
                id: column.integer(),
                email: column.string(),
                role: column.string().backfill("member"),
                createdAt: column.datetime().backfill(createdStamp),
              },
              { primaryKey: ["id"] },
            ),
          ]);
          await expect(client.migrate(v3)).rejects.toMatchObject({
            name: "PlanningError",
            sqlState: "0A000",
          });
          // Column still exists after refusal.
          expect((await client.query('SELECT "legacyNote" FROM users')).rows()).toEqual([
            { legacyNote: "hi" },
          ]);

          // 4. Destructive apply WITH allowDestructive: true succeeds; unmanaged table preserved by default.
          const r3 = await client.migrate(v3, { allowDestructive: true });
          expect(r3.steps.map((s) => s.kind)).toEqual(["drop-column"]);
          await expect(client.query('SELECT "legacyNote" FROM users')).rejects.toThrow();
          expect((await client.query("SELECT id FROM extra_sql")).rows()).toEqual([{ id: 7 }]);

          // 5. schemaOwnsDatabase: false leaves omitted managed tables intact; schemaOwnsDatabase: true
          // refuses dropping omitted managed tables without allowDestructive, drops them with
          // allowDestructive, and always preserves unmanaged raw-SQL tables.
          expect((await client.migrate(schema([]))).steps).toEqual([]);
          expect((await client.query("SELECT id FROM users")).rows()).toEqual([{ id: 1 }]);
          await expect(
            client.migrate(schema([]), { schemaOwnsDatabase: true }),
          ).rejects.toMatchObject({
            name: "PlanningError",
            sqlState: "0A000",
          });
          // 6. expectedVersion conflict surfaces PlanningError (40001).
          await expect(client.migrate(v3, { expectedVersion: 9999 })).rejects.toMatchObject({
            name: "PlanningError",
            sqlState: "40001",
          });

          // 7. Incompatible type change surfaces an error across the wire.
          const badType = schema([
            table(
              "users",
              {
                id: column.string(),
                email: column.string(),
                role: column.string().backfill("member"),
                createdAt: column.datetime().backfill(createdStamp),
              },
              { primaryKey: ["id"] },
            ),
          ]);
          await expect(client.migrate(badType)).rejects.toThrow(/type|cannot/iu);

          // 8. Dropping the omitted managed table with schemaOwnsDatabase + allowDestructive drops
          // `users` while preserving unmanaged `extra_sql`.
          const r4 = await client.migrate(schema([]), {
            schemaOwnsDatabase: true,
            allowDestructive: true,
          });
          expect(r4.steps.map((s) => s.kind)).toEqual(["drop-table"]);
          await expect(client.query("SELECT id FROM users")).rejects.toThrow();
          expect((await client.query("SELECT id FROM extra_sql")).rows()).toEqual([{ id: 7 }]);
        } finally {
          await client.close();
        }
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });

    it("works directly via MinnowDatabase.open({ backend: new MemoryBackend() })", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const def = schema([
          table(
            "products",
            { id: column.integer(), price: column.number() },
            { primaryKey: ["id"] },
          ),
        ]);
        const result = await db.migrate(def);
        expect(result.steps.map((s) => s.kind)).toEqual(["create-table"]);
        await db.execute("INSERT INTO products (id, price) VALUES (1, 19.5)");
        expect((await db.query("SELECT id, price FROM products")).rows()).toEqual([
          { id: 1, price: 19.5 },
        ]);
      } finally {
        await db.close();
      }
    });

    it("matches in-process migrate() catalog output across composite PK/FKs, domains, checks, defaults, views, and a $minnowLiteralRef column", async () => {
      const stamp = new Date("2026-03-04T05:06:07.890Z");
      const richSchema = schema(
        [
          table(
            "parents",
            {
              tenant: column.integer(),
              id: column.integer(),
              amount: column.numeric({ precision: 12, scale: 3 }),
              status: column.enum(["active", "archived"]),
              createdAt: column.datetime().default(stamp),
              negZero: column.number().default(-0),
              note: column.string().defaultSql("'n/a'"),
              doubled: column.integer().generatedSql("id * 2"),
              $minnowLiteralRef: column.string().default("literal-col-name"),
            },
            {
              primaryKey: ["tenant", "id"],
              checks: [{ name: "chk_positive_id", sql: "id > 0" }],
            },
          ),
          table(
            "refs",
            {
              id: column.integer(),
              label: column.string(),
            },
            { primaryKey: ["id"] },
          ),
          table(
            "children",
            {
              id: column.integer(),
              parentTenant: column.integer(),
              parentId: column.integer(),
              softRef: column.integer().nullable().references("refs", "id", { enforced: false }),
              nullableRef: column
                .integer()
                .nullable()
                .references("refs", "id", { onDelete: "set null" }),
              tag: column.string().backfill(() => "backfilled"),
            },
            {
              primaryKey: ["id"],
              foreignKeys: [
                {
                  name: "fk_children_parents",
                  columns: ["parentTenant", "parentId"],
                  references: { table: "parents", columns: ["tenant", "id"] },
                  onDelete: "cascade",
                },
              ],
            },
          ),
        ],
        {
          views: [
            view("active_parents", {
              sql: "SELECT tenant, id, amount FROM parents WHERE status = 'active'",
              columns: {
                tenant: column.integer(),
                id: column.integer(),
                amount: column.numeric({ precision: 12, scale: 3 }),
              },
            }),
          ],
        },
      );

      const directOwner = await openNativeOwner({ backend: new MemoryBackend() });
      const wireOwner = await openNativeOwner({ backend: new MemoryBackend() });
      try {
        const directConn = await connectClient(directOwner);
        const wireConn = await connectClient(wireOwner);
        try {
          const directPlan = await (directOwner.engine as CatalogOwnerEngine).migrate(richSchema);
          const wirePlan = await wireConn.client.migrate(richSchema);
          expect(wirePlan.steps.map((s) => s.kind)).toEqual(directPlan.steps.map((s) => s.kind));

          const directCatalog = await directConn.client.describeCatalog();
          const wireCatalog = await wireConn.client.describeCatalog();
          expect(wireCatalog).toEqual(directCatalog);
          expect(await wireConn.client.catalog()).toEqual(await directConn.client.catalog());

          // Verify the column literally named "$minnowLiteralRef" works end to end.
          await wireConn.client.execute(
            `INSERT INTO parents (tenant, id, amount, status, "createdAt", "negZero") VALUES (1, 10, 12.345, 'active', $1, $2)`,
            [stamp, -0],
          );
          expect(
            (
              await wireConn.client.query(`SELECT "$minnowLiteralRef", doubled FROM parents`)
            ).rows(),
          ).toEqual([{ $minnowLiteralRef: "literal-col-name", doubled: 20 }]);
        } finally {
          await directConn.close();
          await wireConn.close();
        }
      } finally {
        await directOwner.close();
        await wireOwner.close();
        expect(directOwner.governor.usedBytes).toBe(0);
        expect(wireOwner.governor.usedBytes).toBe(0);
      }
    });

    it("charges MemorySnapshotScratch to the governor and refuses over-cap imports cleanly with SQLSTATE 53200", async () => {
      const owner = await openNativeOwner({
        backend: new MemoryBackend(),
        memoryLimitBytes: 24 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        try {
          await client.execute("CREATE TABLE keep (id INT PRIMARY KEY, v TEXT)");
          await client.execute("INSERT INTO keep VALUES (1, 'intact')");
          // Stream 30 MiB of snapshot chunks into a 24 MiB MemoryBackend owner: must refuse
          // cleanly with SQLSTATE 53200 during spooling without unbounded uncharged RAM growth.
          const oneMiB = new Uint8Array(1 << 20);
          await expect(
            client.importSnapshotStream(
              (async function* () {
                for (let i = 0; i < 30; i++) yield oneMiB;
              })(),
            ),
          ).rejects.toMatchObject({
            name: "MemoryAdmissionError",
            code: "MINNOW_MEMORY_ADMISSION",
            sqlState: "53200",
          });

          // Repeated over-cap refusal leaves governor steady (zero scratch grant leak) and
          // preserves existing data intact.
          const afterFirst = owner.governor.usedBytes;
          const second = await connectClient(owner);
          try {
            await expect(
              second.client.importSnapshotStream(
                (async function* () {
                  for (let i = 0; i < 30; i++) yield oneMiB;
                })(),
              ),
            ).rejects.toMatchObject({
              name: "MemoryAdmissionError",
              code: "MINNOW_MEMORY_ADMISSION",
              sqlState: "53200",
            });
          } finally {
            await second.close();
          }
          expect(owner.governor.usedBytes).toBe(afterFirst);
          const fresh = await connectClient(owner);
          try {
            expect((await fresh.client.query("SELECT id, v FROM keep")).rows()).toEqual([
              { id: 1, v: "intact" },
            ]);
          } finally {
            await fresh.close();
          }
        } finally {
          await client.close();
        }
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });

    it("propagates MemoryAdmissionError (SQLSTATE 53200) cleanly across the wire for exportSnapshot and migrate", async () => {
      // A 24 MiB cap opens the native owner cleanly, then leaves less than exportSnapshot's
      // 9 MiB (8 MiB work + 1 MiB transport) and less than migrate's 4 MiB identity scan when
      // permanent pressure is registered.
      const owner = await openNativeOwner({
        backend: new MemoryBackend(),
        memoryLimitBytes: 24 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        try {
          await client.migrate(schema([table("seq_t", { id: column.integer().unique() })]));
          const unregisterPermanent = owner.governor.registerPermanent(
            () => 18 << 20,
            "test permanent pressure",
          );
          try {
            await expect(client.exportSnapshot()).rejects.toMatchObject({
              name: "MemoryAdmissionError",
              code: "MINNOW_MEMORY_ADMISSION",
              sqlState: "53200",
            });
            await expect(
              client.migrate(
                schema([table("seq_t", { id: column.integer().unique().autoIncrement() })]),
              ),
            ).rejects.toMatchObject({
              name: "MemoryAdmissionError",
              code: "MINNOW_MEMORY_ADMISSION",
              sqlState: "53200",
            });
          } finally {
            unregisterPermanent();
          }
        } finally {
          await client.close();
        }
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });
  });

  describe("storageStats() across MinnowDatabase.open and OwnerServer/MessageChannel", () => {
    it("reports non-negative storage stats before and after writes on both MemoryBackend and SimBackend", async () => {
      // 1. Direct MinnowDatabase.open({ backend: new MemoryBackend() })
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const before = await db.storageStats();
        expect(before.appliedLsn).toBe(0);
        expect(before.durableLsn).toBe(0);
        expect(before.logBytes).toBeGreaterThanOrEqual(0);
        expect(before.memtableBytes).toBeGreaterThanOrEqual(0);
        expect(before.frozenMemtables).toBeGreaterThanOrEqual(0);
        expect(before.frozenMemtableBytes).toBeGreaterThanOrEqual(0);
        expect(before.borrowedChunkBytes).toBeGreaterThanOrEqual(0);
        expect(before.garbageBytes).toBeGreaterThanOrEqual(0);
        expect(before.pins).toBeGreaterThanOrEqual(0);
        expect(before.backpressure).toBe(false);

        await db.execute("CREATE TABLE kv (k INT PRIMARY KEY, v TEXT)");
        await db.execute("INSERT INTO kv VALUES (1, 'alpha'), (2, 'beta')");

        const after = await db.storageStats();
        expect(after.appliedLsn).toBeGreaterThan(before.appliedLsn);
        expect(after.durableLsn).toBeGreaterThanOrEqual(after.appliedLsn);
        expect(after.logBytes).toBeGreaterThan(0);
        expect(after.memtableBytes).toBeGreaterThan(0);
        expect(after.pins).toBeGreaterThanOrEqual(0);
        expect(after.garbageBytes).toBeGreaterThanOrEqual(0);
      } finally {
        await db.close();
      }

      // 2. Real OwnerServer / ProtocolClient MessageChannel pair
      const owner = await openNativeOwner({
        backend: new SimBackend(new SimDisk()),
        memoryLimitBytes: 64 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        try {
          const s0 = await client.storageStats();
          expect(s0.appliedLsn).toBe(0);
          await client.execute("CREATE TABLE logs (id INT PRIMARY KEY, msg TEXT)");
          await client.execute("INSERT INTO logs VALUES (1, 'hello')");
          const s1 = await client.storageStats();
          expect(s1.appliedLsn).toBeGreaterThan(0);
          expect(s1.durableLsn).toBeGreaterThanOrEqual(s1.appliedLsn);
          expect(s1.logBytes).toBeGreaterThan(0);
        } finally {
          await client.close();
        }
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });
  });

  describe("AbortSignal cancellation and zero governor leak", () => {
    it("honors AbortSignal on exportSnapshot, importSnapshot, importSnapshotStream, migrate, and storageStats without leaking governor bytes", async () => {
      const owner = await openNativeOwner({
        backend: new SimBackend(new SimDisk()),
        memoryLimitBytes: 64 << 20,
      });
      try {
        const { client } = await connectClient(owner);
        try {
          await client.execute("CREATE TABLE keep (id INT PRIMARY KEY, v TEXT)");
          await client.execute("INSERT INTO keep VALUES (1, 'original')");
          const validSnapshot = await client.exportSnapshot();

          // Pre-aborted signals reject with exact signal.reason.
          const preAbort = new AbortController();
          const reason = new Error("caller cancelled");
          preAbort.abort(reason);

          await expect(client.exportSnapshot({ signal: preAbort.signal })).rejects.toBe(reason);
          await expect(
            client.importSnapshot(validSnapshot, { signal: preAbort.signal }),
          ).rejects.toBe(reason);
          await expect(
            client.migrate(schema([table("never", { id: column.integer() })]), {
              signal: preAbort.signal,
            }),
          ).rejects.toBe(reason);
          await expect(client.storageStats({ signal: preAbort.signal })).rejects.toBe(reason);

          // Mid-stream abort during importSnapshotStream preserves the existing database.
          const midAbort = new AbortController();
          const midReason = new Error("aborted mid-stream");
          await expect(
            client.importSnapshotStream(
              (async function* () {
                yield validSnapshot.subarray(0, 64);
                midAbort.abort(midReason);
                yield validSnapshot.subarray(64);
              })(),
              { signal: midAbort.signal },
            ),
          ).rejects.toBe(midReason);

          // After an aborted import, reconnect with a fresh client and confirm old data stands.
          const afterAbort = await connectClient(owner);
          try {
            expect((await afterAbort.client.query("SELECT id, v FROM keep")).rows()).toEqual([
              { id: 1, v: "original" },
            ]);
          } finally {
            await afterAbort.close();
          }
        } finally {
          await client.close();
        }
      } finally {
        await owner.close();
        expect(owner.governor.usedBytes).toBe(0);
      }
    });
  });
});
