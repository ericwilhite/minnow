import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { describe, expect, it } from "vitest";
import {
  commerceEntities,
  relationalRowCount,
  relationalTotalRows,
  type EntityDefinition,
} from "./benchmark";
import { createSecondaryIndexes, createTableSql, secondaryIndexSql } from "./engines/shared";

describe("benchmark scenarios", () => {
  it("scales entity row counts and executes every non-PK secondary index statement", async () => {
    expect(relationalTotalRows(1)).toBe(95_616);
    expect(relationalRowCount("sales_channels", 100)).toBe(600);
    expect(relationalRowCount("order_events", 100)).toBe(2_500_000);
    expect(relationalRowCount("audit_events", 100)).toBe(2_200_000);
    expect(
      commerceEntities.every((entity) =>
        (entity.secondaryIndexes ?? []).every(
          (column) =>
            column !== entity.primaryKey &&
            entity.columns.some((definition) => definition.name === column),
        ),
      ),
    ).toBe(true);
    const expected = secondaryIndexSql(commerceEntities);
    const executed: string[] = [];
    await createSecondaryIndexes(commerceEntities, (sql) => {
      executed.push(sql);
    });
    expect(expected).toHaveLength(81);
    expect(executed).toEqual(expected);
  });

  it("builds the shared workload indexes in Minnow's catalog", async () => {
    const parent: EntityDefinition = {
      name: "parents",
      rows: () => 1,
      primaryKey: "parent_id",
      columns: [
        {
          name: "parent_id",
          type: "number",
          estimatedBytesPerRow: 8,
          valueAt: () => 1,
        },
      ],
    };
    const child: EntityDefinition = {
      name: "children",
      rows: () => 1,
      primaryKey: "child_id",
      secondaryIndexes: ["parent_id"],
      columns: [
        {
          name: "child_id",
          type: "number",
          estimatedBytesPerRow: 8,
          valueAt: () => 1,
        },
        {
          name: "parent_id",
          type: "number",
          estimatedBytesPerRow: 8,
          valueAt: () => 1,
        },
      ],
    };
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute(createTableSql(parent));
      await database.execute(createTableSql(child));
      await database.execute("INSERT INTO children (child_id, parent_id) VALUES (1, 1)");

      await createSecondaryIndexes([parent, child], (sql) => database.execute(sql));

      const catalog = await database.describeCatalog();
      const table = catalog.tables.find(({ name }) => name === "children");
      const index = table?.indexes.find(({ name }) => name === "idx_children_parent_id");
      expect(index).toMatchObject({
        name: "idx_children_parent_id",
        state: "ready",
      });
      expect(index?.columnIds).toEqual([
        table?.columns.find(({ name }) => name === "parent_id")?.id,
      ]);
    } finally {
      await database.close();
    }
  });
});
