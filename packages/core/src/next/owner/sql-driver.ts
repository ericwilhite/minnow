/** Adapter boundary satisfied directly by `MinnowDatabase` and `MinnowDatabaseClient`. */
import type { CallOptions, SqlExecutor, TransactionOptions } from "./api.js";
import type { CatalogDescription } from "./inspection.js";

/** Canonical Results and cursors, including exact int8/NUMERIC/temporal values. */
export type MinnowSqlExecutor = Pick<SqlExecutor, "query" | "execute" | "cursor" | "prepare">;

/** SQL plus isolated callback sessions and structured catalog introspection. */
export interface MinnowSqlDriver extends MinnowSqlExecutor {
  transaction<T>(body: (tx: SqlExecutor) => Promise<T>, options?: TransactionOptions): Promise<T>;
  describeCatalog(options?: CallOptions): Promise<CatalogDescription>;
  catalog?(options?: CallOptions): Promise<unknown>;
}
