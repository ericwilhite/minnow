import type { CompiledStatement } from "../../engine/query.js";
/** Native-only statements kept separate from the shipped compiler DTO. */
export type NativeStatement =
  CompiledStatement | { kind: "drop-type" | "drop-sequence"; name: string; ifExists?: boolean };
