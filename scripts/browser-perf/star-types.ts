import type { EntityDefinition } from "../../apps/site/bench/benchmark.ts";

/** The generated strings that hold a JSON document. */
const JSON_COLUMNS: readonly string[] = ["documents.data"];

/** Shared by the timed loaders and PostgreSQL reference. Published 0.x uses logical types. */
export function starTypes(
  entity: EntityDefinition,
  scale: number,
): Array<{ duckdb: string; sqlite: string; next: string }> {
  return entity.columns.map((column) => {
    if (JSON_COLUMNS.includes(`${entity.name}.${column.name}`))
      return { duckdb: "VARCHAR", sqlite: "TEXT", next: "JSONB" };
    if (column.type === "string") return { duckdb: "VARCHAR", sqlite: "TEXT", next: "TEXT" };
    if (column.type === "boolean") return { duckdb: "BOOLEAN", sqlite: "INTEGER", next: "BOOLEAN" };
    if (column.type === "datetime")
      return { duckdb: "TIMESTAMP", sqlite: "TEXT", next: "TIMESTAMP" };
    // As in measurements.md, use INTEGER where every sampled value is integral.
    const rows = entity.rows(scale);
    let integral = true;
    for (let i = 0; i < Math.min(rows, 5000) && integral; i++) {
      const value = column.valueAt(i, rows, scale);
      if (value !== null && !Number.isInteger(value)) integral = false;
    }
    return integral
      ? { duckdb: "INTEGER", sqlite: "INTEGER", next: "INTEGER" }
      : { duckdb: "DOUBLE", sqlite: "REAL", next: "DOUBLE PRECISION" };
  });
}
