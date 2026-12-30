/** Public 1.0 SQL parser entry for client-side syntax diagnostics and statement classification. */
import { catalogDrop, isMergeNothingAction } from "../../../engine/catalog-ddl-sources.js";
import { SqlCompileError } from "../../../engine/errors.js";
import {
  compileStatement as parseStatement,
  type CompiledStatement,
} from "../../../engine/query.js";
export { compileQuery, type CompiledStatement } from "../../../engine/query.js";
export { SqlCompileError } from "../../../engine/errors.js";
export type { CompiledQuery } from "../../../plan/model.js";

/** The form of `statement` that `CompiledStatement` has no way to say, if it has one. */
function unnamedForm(statement: CompiledStatement): string | undefined {
  const dropped = catalogDrop(statement);
  if (dropped !== undefined) return `DROP ${dropped.toUpperCase()}`;
  return statement.kind === "merge" &&
    statement.branches.some(({ action }) => isMergeNothingAction(action))
    ? "MERGE with DO NOTHING"
    : undefined;
}

/**
 * Compiles one statement and says what it is. It throws for SQL the engine cannot read, and for
 * the few forms the engine runs but the result has no name for.
 */
export function compileStatement(sql: string): CompiledStatement {
  const statement = parseStatement(sql);
  const form = unnamedForm(statement);
  if (form === undefined) return statement;
  const text = sql.trimStart();
  throw new SqlCompileError(
    `compileStatement cannot describe ${form}`,
    sql.length - text.length,
    text.trimEnd().length,
  );
}
