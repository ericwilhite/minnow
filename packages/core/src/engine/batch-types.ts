import type { BatchValue } from "./batch.js";

/** One materialized row, keyed by column name. */
export type DatabaseRow = Record<string, Exclude<BatchValue, null> | null>;
