export const MAX_PHYSICAL_COLUMN_BYTE_LENGTH = 64 * 1024 * 1024;
/**
 * Hard row ceiling for one physical block. Bitmap columns otherwise fit 268 million rows under
 * the byte limit, which would require an unsafe decoded JS array even for a valid block.
 */
export const MAX_BLOCK_ROW_COUNT = 1_048_576;
export const BLOCK_HEADER_LENGTH = 44;
export const MAX_BLOCK_METADATA_BYTE_LENGTH = 1_024;
/** Absolute persisted value ceiling: envelope + metadata + maximum stored payload. */
export const MAX_STORED_BLOCK_BYTE_LENGTH =
  BLOCK_HEADER_LENGTH + MAX_BLOCK_METADATA_BYTE_LENGTH + MAX_PHYSICAL_COLUMN_BYTE_LENGTH;

export const logicalTypes = ["boolean", "number", "string", "datetime"] as const;

export type LogicalType = (typeof logicalTypes)[number];
export type Compression = "raw" | "gzip";

export interface ColumnValues {
  boolean: boolean;
  number: number;
  string: string;
  datetime: Date;
}

type ColumnInputByType = {
  [Type in LogicalType]: {
    type: Type;
    values: ReadonlyArray<ColumnValues[Type] | null>;
  };
};

type DecodedColumnByType = {
  [Type in LogicalType]: {
    type: Type;
    values: Array<ColumnValues[Type] | null>;
  };
};

export type ColumnInput<T extends LogicalType = LogicalType> = ColumnInputByType[T];
export type DecodedColumn<T extends LogicalType = LogicalType> = DecodedColumnByType[T];

export interface ZoneMap {
  min: number;
  max: number;
}

export interface BlockMetadata {
  zoneMap?: ZoneMap;
}

export interface BlockDescription {
  formatVersion: number;
  headerLength: number;
  metadataLength: number;
  type: LogicalType;
  compression: Compression;
  rowCount: number;
  nullCount: number;
  encodedLength: number;
  storedLength: number;
  /** CRC32 of the uncompressed physical column bytes. */
  checksum: number;
  /** CRC32 of the stored payload bytes, independently verifiable without decompression. */
  storedChecksum: number;
  metadata: BlockMetadata;
}

export interface DecodedBlock<T extends LogicalType = LogicalType> {
  description: BlockDescription & { type: T };
  column: DecodedColumn<T>;
}

/**
 * An uncompressed physical column payload. `bytes` uses the canonical v2 column encoding
 * documented in `apps/site/content/docs/reference/architecture.mdx`.
 */
export interface PhysicalColumnPayload<T extends LogicalType = LogicalType> {
  type: T;
  rowCount: number;
  bytes: Uint8Array;
}

/** A physical payload whose structure and values have been checked. */
export interface ValidatedPhysicalColumn<
  T extends LogicalType = LogicalType,
> extends PhysicalColumnPayload<T> {
  nullCount: number;
  metadata: BlockMetadata;
}

/** A half-open row range to append to a new physical column. */
export interface PhysicalColumnRange<T extends LogicalType = LogicalType> {
  column: PhysicalColumnPayload<T>;
  start: number;
  end: number;
}

/**
 * Exact output sizing and canonical metadata for a set of physical row
 * ranges. Measuring does not allocate the output byte buffer.
 */
export interface PhysicalColumnMeasurement<T extends LogicalType = LogicalType> {
  type: T;
  rowCount: number;
  nullCount: number;
  /** Bytes occupied by the leading validity bitmap. */
  validityByteLength: number;
  /** All bytes after the validity bitmap, including string offsets and content. */
  valueByteLength: number;
  /** UTF-8 content bytes for strings; zero for every fixed-width type. */
  stringContentByteLength: number;
  /** The exact output allocation: validity plus value bytes. */
  encodedByteLength: number;
  metadata: BlockMetadata;
}

export interface DecodedPhysicalBlock<T extends LogicalType = LogicalType> {
  description: BlockDescription & { type: T };
  column: ValidatedPhysicalColumn<T>;
}
