/**
 * Where a column's `missing` value came from (`ColumnDef.missing`): the default of SQL's
 * `ALTER TABLE ... ADD COLUMN`, or a backfill that a schema declared.
 *
 * `db.migrate()` refuses a schema that drops or changes a backfill it declared before. A value that
 * SQL gave is no such declaration, and nothing else in the catalog tells them apart: SET DEFAULT,
 * DROP DEFAULT and a migration all change the column's default afterwards.
 *
 * The stored form says it without a field of its own. A present value may be stored with no validity
 * bitmap or with one whose bit is set, and both read the same. A declared backfill has none. A value
 * from SQL has the bitmap.
 */
import type { FlatVector } from "../vector/vector.js";
import type { ColumnDef } from "./catalog.js";

/** `value`, marked as what SQL's ADD COLUMN gave the rows already there. */
export function sqlAddedValue(value: FlatVector): FlatVector {
  return { ...value, validity: Uint32Array.of(1) };
}

export function isSqlAddedValue({ missing }: Pick<ColumnDef, "missing">): boolean {
  return missing !== null && missing.validity !== null;
}
