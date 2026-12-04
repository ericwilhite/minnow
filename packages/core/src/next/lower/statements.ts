import type { CompiledStatement } from "../../engine/query.js";
/** Native-only statements do not add rebuild semantics to the shipped compiler DTO. */
export type NativeStatement =
  | Exclude<CompiledStatement, { kind: "create-table-as" }>
  | CreateTableAsStatement
  | { kind: "drop-type" | "drop-sequence"; name: string; ifExists?: boolean };

/**
 * CREATE TABLE AS with what next/ reads from its tokens (frontend.ts `createTableAsParts`): the
 * query as written, from its first token to its last, and WITH NO DATA.
 */
export type CreateTableAsStatement = Extract<CompiledStatement, { kind: "create-table-as" }> & {
  readonly querySql: string;
  readonly noData?: true;
};
