/**
 * The value-level slice of the durable registry (durable-format.ts): the codecs, header layouts and
 * catalog limits that a decoded value or result column needs, and nothing that only storage needs.
 * It is a side-effect-free leaf so the client and live entries (which decode values and frames but
 * never open storage) do not load the whole registry or run its native profile check at module
 * initialization. durable-format.ts composes `DURABLE_CODECS` and `DURABLE_FORMATS` from these very
 * objects, so the registry, its vocabulary fingerprint and every native profile guard see exactly
 * the same values: a change here is a change to the durable vocabulary.
 */
import { DurableFormatError } from "./errors.js";

export type FormatErrorType = new (message: string) => Error & { readonly code: string };
export interface FormatField {
  readonly name: string;
  readonly offset: number;
  readonly width: 1 | 2 | 4;
  readonly values?: readonly number[];
  /** Permitted bits; every other bit is reserved-zero. */
  readonly mask?: number;
}
/** Header selectors can name an outer envelope (manifest envelope1) plus its logical version13. */
export interface Format {
  readonly magic: number | null;
  readonly version: number;
  readonly parent?: string;
  readonly versionIn: "header" | "magic" | "parent" | "platform";
  readonly fields: readonly FormatField[];
  /** Canonical refusals on already assigned lanes; no new accepted vocabulary. */
  readonly canonicalFields?: readonly FormatField[];
  readonly paddingZero?: number;
  readonly decoder: string;
  readonly state: "implemented" | "design";
}
export const magic = (value: number): FormatField => ({
  name: "magic",
  offset: 0,
  width: 4,
  values: [value],
});
export const version = (offset: number, width: 1 | 2 | 4 = 1): FormatField => ({
  name: "version",
  offset,
  width,
  values: [1],
});
export const zero = (offset: number, width: 1 | 2 | 4): FormatField => ({
  name: "reserved",
  offset,
  width,
  mask: 0,
});
export const envelope = (value: number, decoder: string) =>
  ({
    magic: value,
    version: 1,
    versionIn: "header",
    fields: [magic(value), version(4)],
    decoder,
    state: "implemented",
  }) as const satisfies Format;

export const inherited = (parent: string, decoder: string, fields: readonly FormatField[] = []) =>
  ({
    magic: null,
    version: 1,
    versionIn: "parent",
    parent,
    fields,
    decoder,
    state: "implemented",
  }) as const satisfies Format;

/** Value codecs; `DURABLE_CODECS` carries each under the same name. */
export const VALUE_CODECS = {
  column: {
    bool: 1,
    i32: 2,
    f64: 3,
    f32: 4,
    int64: 5,
    decimal: 6,
    varlen: 7,
    fixed16: 8,
    interval: 9,
  },
  arrayElement: {
    bool: 1,
    int16: 2,
    int32: 3,
    int64: 4,
    float32: 5,
    float64: 6,
    decimal: 7,
    date: 8,
    time: 9,
    timestamp: 10,
    timestamptz: 11,
    interval: 12,
    text: 13,
    bytes: 14,
    uuid: 15,
    enum: 16,
  },
  arrayDimensions: 6,
  decimalSpecialTag: { finite: 0, nan: 1, positiveInfinity: 2, negativeInfinity: 3 },
  boolean: [0, 1],
  decimalSpecial: [0, 1, 2, 3],
  integerRepr: [0, 1],
  decimalRepr: [0, 1, 2],
} as const;

/** Lead-confirmed catalog1 allocation; selectors are isolated at stage1 integration. */
export const CATALOG_NATIVE_GRAMMAR = {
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
} as const;

/** Value header layouts; `DURABLE_FORMATS` carries each under the same name. */
export const VALUE_FORMATS = {
  arrayValue: {
    magic: null,
    version: 1,
    versionIn: "header",
    fields: [
      version(0),
      {
        name: "element",
        offset: 1,
        width: 1,
        values: [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
      },
      { name: "dimensions", offset: 2, width: 1, values: [0, 1, 2, 3, 4, 5, 6] },
      { name: "flags", offset: 3, width: 1, mask: 1 },
    ],
    decoder: "decodeArrayValue",
    state: "implemented",
  },
  column: inherited("commitBody", "decodeColumn", [
    { name: "layout", offset: 0, width: 1, values: [1, 2, 3, 4, 5, 6, 7, 8, 9] },
  ]),
} as const satisfies Readonly<Record<string, Format>>;
export type ValueFormatName = keyof typeof VALUE_FORMATS;

export function requireTag<T extends number | string | boolean>(
  value: T,
  allowed: readonly T[],
  what: string,
  ErrorType: FormatErrorType = DurableFormatError,
): void {
  if (!allowed.includes(value)) throw new ErrorType(`Unknown ${what}: ${String(value)}`);
}
export function requireBits(
  value: number,
  mask: number,
  what: string,
  ErrorType: FormatErrorType = DurableFormatError,
): void {
  if ((value & ~mask) !== 0) throw new ErrorType(`Nonzero reserved bits in ${what}`);
}

/** Checks `fields` of a header at the start of `bytes`; `what` names the format in errors. */
export function requireFields(
  what: string,
  fields: readonly FormatField[],
  bytes: Uint8Array,
  ErrorType: FormatErrorType = DurableFormatError,
): void {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  for (const field of fields) {
    if (field.offset + field.width > bytes.length)
      throw new ErrorType(`Truncated ${what} ${field.name}`);
    const value =
      field.width === 1
        ? view.getUint8(field.offset)
        : field.width === 2
          ? view.getUint16(field.offset, true)
          : view.getUint32(field.offset, true);
    if (field.values !== undefined)
      requireTag(value, field.values, `${what} ${field.name}`, ErrorType);
    if (field.mask !== undefined)
      requireBits(value, field.mask, `${what} ${field.name}`, ErrorType);
  }
}

/** `durable-format.ts` `requireHeader` for a value format, without loading the registry. */
export function requireValueHeader(
  format: ValueFormatName,
  bytes: Uint8Array,
  ErrorType: FormatErrorType = DurableFormatError,
): void {
  requireFields(format, VALUE_FORMATS[format].fields, bytes, ErrorType);
}

export function freezeDeep(value: object): void {
  for (const child of Object.values(value) as unknown[])
    if (typeof child === "object" && child !== null) freezeDeep(child);
  Object.freeze(value);
}
freezeDeep(VALUE_CODECS);
freezeDeep(VALUE_FORMATS);
Object.freeze(CATALOG_NATIVE_GRAMMAR);
