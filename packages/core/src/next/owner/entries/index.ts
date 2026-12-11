/** Internal root 1.0 barrel: full thin-client surface plus local `MinnowDatabase` boot API. */
export * from "./client.js";
export { MinnowDatabase } from "../database.js";
export { DEFAULT_MEMORY_LIMIT_BYTES, openNativeOwner } from "../native-boot.js";
export type { NativeBootOptions, NativeOwner } from "../native-boot.js";
