/**
 * The shape of the compiler's `SqlCompileError`, matched by name and fields rather than by class.
 * The console runs before the compiler chunk is fetched and never imports it, so it cannot use
 * `instanceof`; the worker client also rebuilds errors from the wire, where the name survives and
 * the class does not.
 */
export interface LocatedError extends Error {
  offset: number;
  length: number;
}

export function isLocatedError(error: unknown): error is LocatedError {
  return (
    error instanceof Error &&
    error.name === "SqlCompileError" &&
    typeof (error as Partial<LocatedError>).offset === "number" &&
    typeof (error as Partial<LocatedError>).length === "number"
  );
}

export interface CodedError {
  readonly message: string;
  readonly code?: string;
  readonly sqlState?: string;
}

function readStringField(error: object, key: "code" | "sqlState"): string | undefined {
  const value = (error as Record<string, unknown>)[key];
  return typeof value === "string" && value.length > 0 ? value : undefined;
}

/**
 * Formats an error for display, preserving 1.0 typed error metadata (`sqlState` and `code`)
 * alongside the message while leaving plain 0.x errors untouched.
 */
export function messageOf(error: unknown): string {
  if (error === null || error === undefined) return String(error);
  if (typeof error === "string") return error;
  if (typeof error === "number" || typeof error === "boolean" || typeof error === "bigint") {
    return String(error);
  }
  if (typeof error !== "object") return "Unknown error";
  const rawMessage =
    error instanceof Error
      ? error.message
      : typeof (error as Partial<CodedError>).message === "string"
        ? (error as CodedError).message
        : JSON.stringify(error);
  const sqlState = readStringField(error, "sqlState");
  const code = readStringField(error, "code");
  const tags: string[] = [];
  if (sqlState !== undefined && !rawMessage.includes(sqlState)) tags.push(sqlState);
  if (code !== undefined && !rawMessage.includes(code)) tags.push(code);
  return tags.length > 0 ? `[${tags.join(" · ")}] ${rawMessage}` : rawMessage;
}
