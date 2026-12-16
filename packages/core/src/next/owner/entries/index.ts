/** Public root 1.0 barrel: full client surface, `MinnowDatabase`, schema DSL, and `parseJson`. */
export * from "./client.js";
export { MinnowDatabase } from "../database.js";
export { DEFAULT_MEMORY_LIMIT_BYTES, openNativeOwner } from "../native-boot.js";
export type { NativeBootOptions, NativeOwner } from "../native-boot.js";
export { readSnapshotSummary } from "../snapshot-api.js";
export { parseJson } from "../../../block-format/json-parse.js";
export * from "../../../engine/schema.js";
