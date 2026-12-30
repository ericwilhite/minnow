/** Native catalog format 1 constants. */
export const CATALOG_NATIVE_GRAMMAR = Object.freeze({
  version: 1,
  recordVersion: 1,
  expressionDialect: 1,
  rootMagic: 0x5452434d,
  pageMagic: 0x4750434d,
  streamMagic: 0x5441434d,
  changeMagic: 0x4748434d,
  pageBytes: 256 * 1024,
  fanOut: 64,
  maximumDepth: 8,
  maximumEnumLabels: 65536,
  maximumEnumLabelBytes: 63,
} as const);

/** Current native enum sort keys store a two-byte declaration rank. */
export const ENUM_LABEL_LIMIT = CATALOG_NATIVE_GRAMMAR.maximumEnumLabels;
export const ENUM_LABEL_BYTES = CATALOG_NATIVE_GRAMMAR.maximumEnumLabelBytes;
