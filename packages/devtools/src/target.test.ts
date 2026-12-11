import type { MinnowDatabase } from "@minnowdb/core";
import type { MinnowDatabaseClient } from "@minnowdb/core/client";
import { describe, expect, it } from "vitest";
import {
  isCursorTarget,
  isEditableTarget,
  isExplainDescription,
  isSnapshotTarget,
  resolveTarget,
  runsOffMainThread,
  type DevtoolsTarget,
  type NativeDevtoolsAttachable,
  type SnapshotTarget,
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

  it("is satisfied by the real database and the worker client", () => {
    // Type-level only: the capability is declared structurally so both classes qualify as they
    // are. If either signature drifts, this stops compiling.
    const fromDatabase: (database: MinnowDatabase) => SnapshotTarget = (database) => database;
    const fromClient: (client: MinnowDatabaseClient) => SnapshotTarget = (client) => client;
    expect([fromDatabase, fromClient].every((narrow) => typeof narrow === "function")).toBe(true);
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
  it("adapts a 1.0 NativeDevtoolsAttachable into a full DevtoolsTarget", async () => {
    const native: NativeDevtoolsAttachable = {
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
    expect(isExplainDescription(explained)).toBe(true);
    if (isExplainDescription(explained)) {
      expect(explained.text).toBe("Scan(users)");
    }
  });
});
