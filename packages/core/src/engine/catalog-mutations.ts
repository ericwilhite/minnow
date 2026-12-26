import type {
  ColumnDefault,
  ColumnGenerated,
  SimpleDataType,
  SqlDomain,
} from "../storage/types.js";
import type { ForeignKeyDefinition, UniqueConstraintDefinition } from "./query.js";

export interface ColumnDefinition {
  name: string;
  type: SimpleDataType;
  /** SQL integer-domain guard; ordinary API number columns remain finite Float64 values. */
  integer?: true;
  /** PostgreSQL logical domain over the primitive storage type. */
  sqlDomain?: SqlDomain;
  /**
   * Datetime columns only: `TIMESTAMP` (without time zone). SQL text renders the value with no
   * zone, `2026-01-02 03:04:05`. Absent is `TIMESTAMPTZ`, whose text ends in `+00`. Values are
   * the same UTC instants either way, and JavaScript receives a `Date` for both.
   */
  withoutTimeZone?: true;
  nullable?: boolean;
  /** Fills omitted or SQL DEFAULT slots at insert time; never applied at read time. */
  defaultValue?: ColumnDefault;
  /** Stored expression over sibling columns; callers cannot assign this column. */
  generatedValue?: ColumnGenerated;
  /** String columns only: the closed set of values writes must draw from. */
  enumValues?: readonly string[];
  /** What rows written before this column existed read as, instead of NULL. */
  backfill?: boolean | number | string | Date;
}

export interface CreateTableInput {
  name: string;
  columns: readonly ColumnDefinition[];
  /** Row conditions every written row must satisfy (E141-06); each is a boolean SQL expression. */
  checks?: ReadonlyArray<{ name: string; sql: string }>;
  /** Marks the table as created from a schema, which lets a later migration drop it. */
  managed?: boolean;
  /** References to a parent PRIMARY/unique row-addressing key. */
  foreignKeys?: readonly ForeignKeyDefinition[];
  uniqueKey?: string;
  /** PostgreSQL composite PRIMARY KEY, backed by a hidden canonical tuple locator. */
  compositePrimaryKey?: readonly string[];
  /** Independently enforced PostgreSQL UNIQUE constraints. */
  uniqueConstraints?: readonly UniqueConstraintDefinition[];
}
