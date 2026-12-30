import type { CompiledStatement } from "../../engine/query.js";
/** The statements lowering accepts: the front end's, and the two it does not describe itself. */
export type NativeStatement =
  CompiledStatement | { kind: "drop-type" | "drop-sequence"; name: string; ifExists?: boolean };
