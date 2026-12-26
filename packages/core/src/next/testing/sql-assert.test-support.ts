/** Shared SQLSTATE extraction helpers for differential and integration tests. */

/** Returns an error's PostgreSQL SQLSTATE (`sqlState` from Minnow or `code` from PGlite), or null. */
export function sqlStateOf(error: unknown): string | null {
  if (typeof error === "object" && error !== null) {
    if ("sqlState" in error && typeof error.sqlState === "string") return error.sqlState;
    if ("code" in error && typeof error.code === "string") return error.code;
  }
  return null;
}

/** Runs `fn` and returns its thrown SQLSTATE, or null if it resolves; rethrows non-SQL errors. */
export async function captureSqlState(fn: () => Promise<unknown>): Promise<string | null> {
  try {
    await fn();
    return null;
  } catch (error) {
    const state = sqlStateOf(error);
    if (state !== null) return state;
    throw error;
  }
}

/** Converts a scalar SQL query cell to comparable text. */
export function asText(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean")
    return String(value);
  return JSON.stringify(value);
}
