/**
 * The OLTP (key- and range-lookup) reads, checked at unit speed against the 1.0 engine.
 */
import { MinnowDatabase, type Row } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { describe, expect, it } from "vitest";
import { commerceEntities, generateEntityBatch } from "./benchmark";
import { createTableSql } from "./engines/shared";
import { buildReferenceQueryContext, referenceQueryDefinitions } from "./worker/reference-suite";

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

const cell = (value: unknown): unknown => {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "string" && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z?$/.test(value)) {
    const parsed = Date.parse(value.endsWith("Z") ? value : `${value}Z`);
    if (Number.isFinite(parsed)) return new Date(parsed).toISOString();
  }
  return value;
};
const tuples = (values: readonly unknown[], project: (row: never) => unknown[]): string =>
  JSON.stringify(values.map((row) => project(row as never).map(cell)));

describe("OLTP read queries", () => {
  it("agree across SQL, the JavaScript baseline, and the oracle", async () => {
    const orders = commerceEntities.find((entity) => entity.name === "orders");
    if (orders === undefined) throw new Error("Missing orders entity");
    const definitions = referenceQueryDefinitions(orders.rows(1)).filter(
      (definition) => definition.workload === "oltp",
    );
    expect(definitions.length).toBeGreaterThan(0);

    const needed = new Set<string>(definitions.flatMap((d) => d.tables));
    const tables = new Map<string, Row[]>();
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      for (const entity of commerceEntities) {
        tables.set(entity.name, generatedRows(entity.name));
        if (needed.has(entity.name)) {
          await database.execute(createTableSql(entity));
          const rowCount = entity.rows(1);
          const columns = generateEntityBatch(entity, 0, rowCount, rowCount, 1);
          await database.insert(entity.name, { columns });
        }
      }
      const context = buildReferenceQueryContext(tables);
      for (const definition of definitions) {
        const sqlRows = (await database.query(definition.sql)).rows();
        const oracle = definition.oracle(tables);
        const baseline = definition.baseline(context);
        expect({ id: definition.id, rows: oracle.length }).toEqual({
          id: definition.id,
          rows: definition.expectedRows,
        });
        expect({ id: definition.id, tuples: tuples(sqlRows, definition.project) }).toEqual({
          id: definition.id,
          tuples: tuples(oracle, definition.project),
        });
        expect({ id: definition.id, tuples: tuples(baseline, definition.project) }).toEqual({
          id: definition.id,
          tuples: tuples(oracle, definition.project),
        });
      }
    } finally {
      await database.close();
    }
  }, 60_000);
});
