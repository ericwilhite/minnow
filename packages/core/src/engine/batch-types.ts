/**
 * Batch argument and row shapes shared by the schema DSL, the SQL engine and the retired 0.x
 * database. Type-only, so a published declaration can name them without reaching
 * `engine/database`, which the package does not ship.
 */
import type { ComparisonOperator } from "../plan/model.js";
import type { BatchValue } from "./batch.js";

/** One materialized row, keyed by column name. */
export type DatabaseRow = Record<string, Exclude<BatchValue, null> | null>;

export interface UpsertConflictWhere {
  /** Column of the existing conflicting row to test. */
  column: string;
  operator: ComparisonOperator;
  value: BatchValue;
}

export interface UpsertOptions {
  /** SQL `ON CONFLICT DO UPDATE ... WHERE` semantics over the existing target row. */
  conflictWhere?: UpsertConflictWhere;
}

export interface UpdateBatchInput {
  /** Stable ordinary arrays; do not mutate or expose changing accessors until the write settles. */
  keys: readonly BatchValue[];
  /** Stable ordinary arrays; do not mutate or expose changing accessors until the write settles. */
  changes: Readonly<Record<string, readonly BatchValue[]>>;
}

export interface DeleteBatchInput {
  /** Stable ordinary array; do not mutate or expose changing accessors until the write settles. */
  keys: readonly BatchValue[];
}
