/** Storage-access bridge for reading held group roots without leaking `format/` into `exec/`. */
export type { GroupRoot } from "../format/manifest.js";
export { parseCharge } from "../format/manifest-codec.js";
export { MetadataReader, metadataCachesFor } from "../format/metadata-reader.js";
export type { Held } from "../format/reachable.js";
