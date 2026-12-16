/** Public 1.0 SQL parser entry for client-side syntax diagnostics and statement classification. */
export {
  compileNativeQuery as compileQuery,
  compileNativeStatement as compileStatement,
  type CompiledStatement,
} from "../../../engine/query.js";
export { SqlCompileError } from "../../../engine/errors.js";
export type { CompiledQuery } from "../../../plan/model.js";
