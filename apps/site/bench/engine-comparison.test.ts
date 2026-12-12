import { MinnowDatabase, type Row } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { describe, expect, it } from "vitest";
import { commerceEntities, generateEntityBatch } from "./benchmark";
import { comparisonQueries, createTableSql } from "./engines/shared";
import { referenceQueryDefinitions } from "./worker/reference-suite";

function generatedRows(table: string): Row[] {
  const entity = commerceEntities.find((candidate) => candidate.name === table);
  if (entity === undefined) throw new Error(`Missing entity: ${table}`);
  const rowCount = entity.rows(1);
  const columns = generateEntityBatch(entity, 0, rowCount, rowCount, 1);
  return Array.from({ length: rowCount }, (_, index) =>
    Object.fromEntries(
      entity.columns.map((column) => [column.name, columns[column.name]?.[index]]),
    ),
  ) as Row[];
}

async function seedEntities(names: readonly string[]): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const name of names) {
    const entity = commerceEntities.find((candidate) => candidate.name === name);
    if (entity === undefined) throw new Error(`Missing entity: ${name}`);
    await database.execute(createTableSql(entity));
    const rowCount = entity.rows(1);
    const columns = generateEntityBatch(entity, 0, rowCount, rowCount, 1);
    await database.insert(entity.name, { columns });
  }
  return database;
}

describe("MinnowDatabase comparison SQL", () => {
  it("matches the payment-funnel groups produced from the deterministic dataset", async () => {
    const database = await seedEntities(["payments", "payment_transactions"]);
    try {
      const query = comparisonQueries.find(({ id }) => id === "q6");
      if (query === undefined) throw new Error("Missing q6");
      const actual = (await database.query(query.sql)).rows();
      expect(actual).toEqual([
        {
          payment_status: "captured",
          transaction_status: "declined",
          event_count: 90,
          amount: 16_753.75,
        },
        {
          payment_status: "captured",
          transaction_status: "succeeded",
          event_count: 1_624,
          amount: 309_852.5,
        },
        {
          payment_status: "failed",
          transaction_status: "declined",
          event_count: 16,
          amount: 3_225,
        },
        {
          payment_status: "failed",
          transaction_status: "succeeded",
          event_count: 270,
          amount: 51_418.75,
        },
      ]);
    } finally {
      await database.close();
    }
  });

  it("q16 text search: SQL, baseline, and oracle agree on the scale-1 dataset", async () => {
    const messages = generatedRows("support_messages");
    const orders = generatedRows("orders");
    const definition = referenceQueryDefinitions(orders.length).find(({ id }) => id === "q16");
    if (definition === undefined) throw new Error("Missing q16");
    const database = await seedEntities(["support_messages"]);
    try {
      const tables = new Map([["support_messages", messages]]);
      const norm = (value: unknown): unknown => {
        if (value instanceof Date) return value.toISOString();
        if (
          typeof value === "string" &&
          /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z?$/.test(value)
        ) {
          const parsed = Date.parse(value.endsWith("Z") ? value : `${value}Z`);
          if (Number.isFinite(parsed)) return new Date(parsed).toISOString();
        }
        return value;
      };
      const actual = (await database.query(definition.sql))
        .rows()
        .map((row) => definition.columns.map((column) => norm(row[column])));
      const oracle = definition
        .oracle(tables)
        .map((row) => definition.project(row as Record<string, unknown>).map(norm));
      expect(actual.length).toBe(definition.expectedRows);
      expect(actual).toEqual(oracle);
    } finally {
      await database.close();
    }
  });
});
