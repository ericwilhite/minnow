import type { SqlDomain } from "../storage/types.js";
import type { CatalogColumn, CatalogTable } from "./catalog.js";
import type { AnyTable, MigrationStep } from "./schema.js";

/** Private planner option: compare an existing backfill after native assignment coercion. */
export const coerceMigrationBackfill = Symbol("coerceMigrationBackfill");

/** Private planner option: 1.0 declared types, native defaults/backfills, and secondary indexes. */
export const planNativeSchema = Symbol("planNativeSchema");

export type ExtendedCatalogColumn = CatalogColumn & {
  readonly declaredTypeName?: string;
  readonly nativeDefault?: bigint | Uint8Array;
  readonly nativeBackfill?: bigint | Uint8Array;
  /** SQL's ADD COLUMN gave existing rows this value: no schema declared it as a backfill. */
  readonly backfillFromSql?: true;
};

export interface NativeMigrationHooks {
  readonly onCreateTable: (table: AnyTable, steps: MigrationStep[]) => void;
  readonly resolveNativeBackfill: (
    column: AnyTable["columns"][string],
  ) => bigint | Uint8Array | undefined;
  readonly validateDeclaredBackfill: (column: AnyTable["columns"][string], value: unknown) => void;
  readonly checkDeclaredType: (
    existing: ExtendedCatalogColumn,
    defined: AnyTable["columns"][string],
    tableName: string,
    columnName: string,
  ) => void;
  /** Whether both are arrays of one element type, however its name is written. */
  readonly sameArrayType: (
    existing: SqlDomain | undefined,
    defined: SqlDomain | undefined,
  ) => boolean;
  readonly nativeValuesEqual: (
    left: bigint | Uint8Array | undefined,
    right: bigint | Uint8Array | undefined,
  ) => boolean;
  readonly backfillsEqual: (left: unknown, right: unknown) => boolean | undefined;
  readonly planTableIndexes: (
    record: CatalogTable,
    table: AnyTable,
    renamedColumns: ReadonlyMap<string, string>,
    steps: MigrationStep[],
  ) => { readonly recordAfterIndexDrops: CatalogTable; readonly emitCreates: () => void };
}

export interface NativeBackfillOptions {
  readonly [coerceMigrationBackfill]?: (
    name: string,
    column: AnyTable["columns"][string],
    value: boolean | number | string | Date,
  ) => boolean | number | string | Date;
  readonly [planNativeSchema]?: NativeMigrationHooks;
}
