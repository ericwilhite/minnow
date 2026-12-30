import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import { describe, expect, expectTypeOf, it } from "vitest";
import { isLiveTarget } from "./live.js";
import {
  isCursorTarget,
  isEditableTarget,
  isExplainDescription,
  isSnapshotTarget,
  resolveTarget,
  runsOffMainThread,
  type DevtoolsTarget,
  type DevtoolsClient,
} from "./target.js";

function stubTarget(): DevtoolsTarget {
  return {
    listTables: async () => [],
    query: async () => ({ columns: [], columnDomains: [], rows: [] }),
    explain: async () => "",
    execute: async () => ({ kind: "rows", result: { columns: [], columnDomains: [], rows: [] } }),
  };
}

describe("resolveTarget", () => {
  it("accepts anything with the four methods", () => {
    const target = stubTarget();
    expect(resolveTarget(target)).toBe(target);
  });

  it("unwraps a facade to the driver behind it", () => {
    const driver = stubTarget();
    expect(resolveTarget({ driver })).toBe(driver);
  });

  it("names what is missing rather than failing later inside the panel", () => {
    expect(() => resolveTarget({ query: () => undefined })).toThrow(/listTables/);
    expect(() => resolveTarget({ query: () => undefined })).toThrow(/explain/);
  });

  it("rejects non-objects", () => {
    expect(() => resolveTarget(undefined)).toThrow(TypeError);
    expect(() => resolveTarget("db")).toThrow(TypeError);
  });

  it("reports the outer object's gaps when the driver is no better", () => {
    expect(() => resolveTarget({ driver: {} })).toThrow(/listTables/);
  });
});

describe("isEditableTarget", () => {
  it("requires every keyed write method, since editing needs all three", () => {
    expect(isEditableTarget(stubTarget())).toBe(false);
    const writes = {
      insert: async () => undefined,
      updateBatch: async () => undefined,
      deleteBatch: async () => undefined,
    };
    expect(isEditableTarget(Object.assign(stubTarget(), writes))).toBe(true);
    expect(
      isEditableTarget(
        Object.assign(stubTarget(), { insert: writes.insert, updateBatch: writes.updateBatch }),
      ),
    ).toBe(false);
  });
});

describe("isSnapshotTarget", () => {
  it("requires both halves, since a download with no way back is half a feature", () => {
    expect(isSnapshotTarget(stubTarget())).toBe(false);
    const snapshots = {
      exportSnapshot: async () => new Uint8Array(0),
      importSnapshot: async () => undefined,
    };
    expect(isSnapshotTarget(Object.assign(stubTarget(), snapshots))).toBe(true);
    expect(
      isSnapshotTarget(Object.assign(stubTarget(), { exportSnapshot: snapshots.exportSnapshot })),
    ).toBe(false);
  });

  it("is satisfied by a real 1.0 database and type-checked for the worker client", async () => {
    expectTypeOf<MinnowDatabase>().toExtend<DevtoolsClient>();
    expectTypeOf<MinnowDatabaseClient>().toExtend<DevtoolsClient>();
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const target = resolveTarget(db);
      expect(isSnapshotTarget(target)).toBe(true);
    } finally {
      await db.close();
    }
  });
});

describe("runsOffMainThread", () => {
  it("recognises the worker client by its ready handshake", () => {
    expect(runsOffMainThread(stubTarget())).toBe(false);
    const client: DevtoolsTarget = Object.assign(stubTarget(), {
      ready: async () => undefined,
    });
    expect(runsOffMainThread(client)).toBe(true);
  });
});

describe("1.0 native target adaptation", () => {
  it("adapts a 1.0 DevtoolsClient into a full DevtoolsTarget", async () => {
    const native: DevtoolsClient = {
      describeCatalog: async () => ({
        version: 1,
        catalogVersion: 1,
        tables: [
          {
            id: 1,
            name: "users",
            schemaVersion: 1,
            managed: false,
            primaryKey: 1,
            columns: [
              {
                id: 1,
                name: "id",
                sqlType: "integer",
                typeId: null,
                autoIncrement: false,
                nullable: false,
                defaultSql: null,
                generatedSql: null,
                identity: null,
                enumValues: null,
              },
            ],
            indexes: [
              {
                id: 1,
                name: "users_pkey",
                columnIds: [1],
                directions: ["asc"],
                unique: true,
                kind: "ordered",
                role: "primary",
                state: "ready",
              },
            ],
            checks: [],
            foreignKeys: [],
          },
        ],
        views: [],
        triggers: [],
      }),
      query: async () => ({
        command: "SELECT",
        columns: [{ name: "id", sqlType: "integer", nullable: false }],
        rowCount: 1,
        affectedRows: null,
        rows: () => [{ id: 7 }],
      }),
      execute: async () => ({
        command: "INSERT",
        columns: [],
        rowCount: 0,
        affectedRows: 1,
        rows: () => [],
      }),
      explain: async () => ({
        version: 1,
        catalogVersion: 1,
        command: "SELECT",
        kind: "query",
        text: "Scan(users)",
        parameters: [],
        columns: [{ name: "id", sqlType: "integer", nullable: false }],
      }),
      cursor: async function* () {
        yield {
          command: "SELECT",
          columns: [{ name: "id", sqlType: "integer", nullable: false }],
          rowCount: 1,
          affectedRows: null,
          rows: () => [{ id: 7 }],
        };
      },
      ready: async () => undefined,
    };

    const adapted = resolveTarget(native);
    expect(runsOffMainThread(adapted)).toBe(true);
    expect(isCursorTarget(adapted)).toBe(true);
    const tables = await adapted.listTables();
    expect(tables.map((table) => table.name)).toEqual(["users"]);
    expect(tables[0]?.uniqueKey).toBe("id");
    const rows = await adapted.query("SELECT id FROM users");
    expect(rows.rows).toEqual([{ id: 7 }]);
    const explained = await adapted.explain("SELECT id FROM users");
    expect(explained).toBe("Scan(users)");
    const nativeExplain = await adapted.explainNative?.("SELECT id FROM users");
    expect(isExplainDescription(nativeExplain)).toBe(true);
    if (isExplainDescription(nativeExplain)) {
      expect(nativeExplain.text).toBe("Scan(users)");
    }
  });

  it("preserves duplicate columns via tuples(), rekeys PK edits via SQL UPDATE, avoids precision loss, and handles composite PKs and in-page MinnowDatabase", async () => {
    const executed: Array<{ sql: string; params: readonly unknown[] | undefined }> = [];
    const updated: Array<{ table: string; rows: readonly unknown[] }> = [];
    let liveListener: (() => void) | undefined;
    let liveSnapshot: {
      status: "ready";
      rows: ReadonlyArray<Record<string, unknown>>;
    } = { status: "ready", rows: [{ id: 1, label: "first" }] };

    class MinnowDatabase {
      async describeCatalog() {
        return {
          version: 1 as const,
          catalogVersion: 1,
          tables: [
            {
              id: 1,
              name: "items",
              schemaVersion: 1,
              managed: true,
              primaryKey: 10,
              columns: [
                {
                  id: 1,
                  name: "id",
                  sqlType: "integer",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 2,
                  name: "big_id",
                  sqlType: "bigint",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 3,
                  name: "amount",
                  sqlType: "numeric(20,4)",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 4,
                  name: "at_time",
                  sqlType: "time",
                  typeId: null,
                  autoIncrement: false,
                  nullable: true,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 5,
                  name: "created_at",
                  sqlType: "timestamptz",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
              ],
              indexes: [
                {
                  id: 10,
                  name: "items_pkey",
                  columnIds: [1],
                  directions: ["asc" as const],
                  unique: true,
                  kind: "ordered" as const,
                  role: "primary" as const,
                  state: "ready" as const,
                },
              ],
              checks: [],
              foreignKeys: [],
            },
            {
              id: 2,
              name: "composite_pk",
              schemaVersion: 1,
              managed: true,
              primaryKey: 20,
              columns: [
                {
                  id: 1,
                  name: "a",
                  sqlType: "integer",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 2,
                  name: "b",
                  sqlType: "integer",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
                {
                  id: 3,
                  name: "slug",
                  sqlType: "text",
                  typeId: null,
                  autoIncrement: false,
                  nullable: false,
                  defaultSql: null,
                  generatedSql: null,
                  identity: null,
                  enumValues: null,
                },
              ],
              indexes: [
                {
                  id: 20,
                  name: "composite_pk_pkey",
                  columnIds: [1, 2],
                  directions: ["asc" as const, "asc" as const],
                  unique: true,
                  kind: "ordered" as const,
                  role: "primary" as const,
                  state: "ready" as const,
                },
                {
                  id: 21,
                  name: "composite_pk_slug_uniq",
                  columnIds: [3],
                  directions: ["asc" as const],
                  unique: true,
                  kind: "ordered" as const,
                  role: "unique" as const,
                  state: "ready" as const,
                },
              ],
              checks: [],
              foreignKeys: [],
            },
          ],
          views: [],
          triggers: [],
        };
      }
      async query() {
        return {
          command: "SELECT",
          columns: [
            { name: "id", sqlType: "integer", nullable: false },
            { name: "id", sqlType: "integer", nullable: false },
          ],
          rowCount: 1,
          affectedRows: null,
          rows: () => [{ id: 99 }],
          tuples: () => [[1, 99]],
        };
      }
      async execute(sql: string, params?: readonly unknown[]) {
        executed.push({ sql, params });
        return {
          command: "UPDATE",
          columns: [],
          rowCount: 0,
          affectedRows: 1,
          rows: () => [],
        };
      }
      async explain() {
        return {
          version: 1 as const,
          catalogVersion: 1,
          command: "SELECT",
          kind: "query",
          text: "Scan(items)",
          parameters: [],
          columns: [],
        };
      }
      liveQuery() {
        return {
          subscribe: (listener: () => void) => {
            liveListener = listener;
            return () => undefined;
          },
          getSnapshot: () => liveSnapshot,
          close: () => undefined,
        };
      }
      async insert() {
        return { command: "INSERT", columns: [], rowCount: 0, affectedRows: 1, rows: () => [] };
      }
      async update(table: string, rows: readonly unknown[]) {
        updated.push({ table, rows });
        return { command: "UPDATE", columns: [], rowCount: 0, affectedRows: 1, rows: () => [] };
      }
      async delete() {
        return { command: "DELETE", columns: [], rowCount: 0, affectedRows: 1, rows: () => [] };
      }
      async ready() {
        return undefined;
      }
    }

    const adapted = resolveTarget(new MinnowDatabase());
    // In-page 1.0 MinnowDatabase must not show the off-main-thread badge.
    expect(runsOffMainThread(adapted)).toBe(false);

    const tables = await adapted.listTables();
    const items = tables.find((t) => t.name === "items");
    expect(items?.uniqueKey).toBe("id");
    // BIGINT, NUMERIC, TIME, and TIMESTAMPTZ stay exact strings on 1.0 targets.
    expect(items?.columns.map((c) => [c.name, c.type])).toEqual([
      ["id", "number"],
      ["big_id", "string"],
      ["amount", "string"],
      ["at_time", "string"],
      ["created_at", "string"],
    ]);
    // Composite PK never falls back to a secondary unique index.
    expect(tables.find((t) => t.name === "composite_pk")?.uniqueKey).toBeUndefined();

    // Duplicate column headers stay distinct using tuples().
    const dup = await adapted.query("SELECT a.id, b.id FROM a JOIN b");
    expect(dup.columns).toEqual(["id", "id_2"]);
    expect(dup.rows).toEqual([{ id: 1, id_2: 99 }]);

    // Live query transitioning to 0 rows without `result` preserves column headers.
    const seen: Array<{ columns: string[]; count: number }> = [];
    if (!isLiveTarget(adapted)) throw new Error("Expected adapted target to support liveQueries");
    const live = adapted.liveQueries();
    await live.subscribe("SELECT id, label FROM items", {
      onChange: (r) => seen.push({ columns: r.columns, count: r.rows.length }),
    });
    liveSnapshot = { status: "ready", rows: [] };
    liveListener?.();
    live.close();
    expect(seen).toEqual([
      { columns: ["id", "label"], count: 1 },
      { columns: ["id", "label"], count: 0 },
    ]);

    // Editing a primary key cell executes parameterized SQL UPDATE with old PK in WHERE.
    if (isEditableTarget(adapted)) {
      await adapted.updateBatch("items", { keys: [1], changes: { id: [42] } });
      expect(executed).toEqual([
        { sql: 'UPDATE "items" SET "id" = $1 WHERE "id" = $2', params: [42, 1] },
      ]);
      expect(updated).toEqual([]);
      // Non-PK edit still uses native.update().
      await adapted.updateBatch("items", {
        keys: [42],
        changes: { amount: ["99999999999999999.1234"] },
      });
      expect(updated).toEqual([
        { table: "items", rows: [{ id: 42, amount: "99999999999999999.1234" }] },
      ]);
    } else {
      throw new Error("Expected adapted target to be editable");
    }

    // Almost-1.0 object missing execute lists the native missing methods.
    expect(() =>
      resolveTarget({
        describeCatalog: async () => ({}),
        query: async () => ({}),
        explain: async () => ({}),
      }),
    ).toThrow(/missing: execute/);
  });
});

describe("native deleteBatch before any table listing", () => {
  it("learns the key by listing tables, as updateBatch does", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL)");
      await database.insert("notes", [
        { id: 1, body: "a" },
        { id: 2, body: "b" },
      ]);
      const target = resolveTarget(database) as unknown as {
        deleteBatch(
          table: string,
          input: { keys: unknown[] },
        ): Promise<{ deletedRowCount: number }>;
      };
      expect((await target.deleteBatch("notes", { keys: [1] })).deletedRowCount).toBe(1);
      expect((await database.query("SELECT id FROM notes")).rows()).toEqual([{ id: 2 }]);
    } finally {
      await database.close();
    }
  });
});
