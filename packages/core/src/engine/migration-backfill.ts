import type { AnyTable } from "./schema.js";

/** Private planner option: compare an existing backfill after native assignment coercion. */
export const coerceMigrationBackfill = Symbol("coerceMigrationBackfill");
export interface NativeBackfillOptions {
  readonly [coerceMigrationBackfill]?: (
    name: string,
    column: AnyTable["columns"][string],
    value: boolean | number | string | Date,
  ) => boolean | number | string | Date;
}
