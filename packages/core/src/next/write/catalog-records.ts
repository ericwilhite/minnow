/** MCAT1 schema-addressed records. Field names never appear on wire; field ids are registered.
 * This module is the logical record layer; native page and portable-frame wrappers own IO.
 */
import {
  CATALOG_RECORD_KINDS,
  CATALOG_RECORD_SCHEMAS,
  CATALOG_RESERVED_FIELDS,
  CATALOG_NATIVE_GRAMMAR as grammar,
  DURABLE_CODECS,
} from "../durable-format.js";
import { StoreCorruptionError } from "../storage/contract.js";
import { ByteReader, ByteWriter, utf8Length, type ByteSink } from "./bytes.js";
import type { BufferAllocator } from "./commit-buffers.js";

import {
  catalogInspection,
  requireWritableCatalog,
  UnsupportedCatalogError,
} from "../access/catalog-capabilities.js";
export {
  catalogInspection,
  requireWritableCatalog,
  UnsupportedCatalogError,
} from "../access/catalog-capabilities.js";

export type CatalogRecordKind = keyof typeof CATALOG_RECORD_SCHEMAS;
const reservedFields: Partial<Record<CatalogRecordKind, ReadonlyArray<{ readonly id: number }>>> =
  CATALOG_RESERVED_FIELDS;
const decoder = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });
/** Read-only inspection may skip unknown optional fields. Writable decoding must understand
 * every field, independently of the root's pre-fence minimum-writer capability gate. */
export type CatalogDecodeMode = "read" | "write";
type RecordValue = Record<string, unknown>;
function check(ok: boolean, message: string): asserts ok {
  if (!ok) throw new StoreCorruptionError(message);
}
function uint(reader: ByteReader): number {
  const from = reader.offset,
    value = reader.varuint();
  check(
    reader.offset - from === 1 || (reader.bytes[reader.offset - 1] ?? 0) !== 0,
    "Noncanonical catalog integer",
  );
  return value;
}
function bytes(out: ByteWriter): Uint8Array {
  // Return the charged backing buffer without finish()'s uncharged copy.
  return out.length === out.bytes.length ? out.bytes : out.bytes.subarray(0, out.length);
}
function free(out: ByteWriter): void {
  out.close();
}
function shape(kind: CatalogRecordKind) {
  return CATALOG_RECORD_SCHEMAS[kind] as readonly string[];
}
type CompiledType =
  | { readonly kind: "nullable"; readonly inner: CompiledType }
  | { readonly kind: "array"; readonly item: CompiledType }
  | {
      readonly kind: "s" | "u" | "n" | "b" | "i" | "typed" | "vectorValues" | "integerArray";
    }
  | { readonly kind: "record"; readonly recordKind: CatalogRecordKind };

interface CompiledField {
  readonly id: number;
  readonly idWidth: number;
  readonly name: string;
  readonly type: CompiledType;
  readonly optional: boolean;
  readonly required: boolean;
  readonly flags: number;
}

interface CompiledSchema {
  readonly kind: CatalogRecordKind;
  readonly kindId: number;
  readonly headerWidth: number;
  readonly fields: readonly CompiledField[];
  readonly fieldNames: ReadonlySet<string>;
  readonly requiredFieldNames: readonly string[];
  readonly reservedIds: ReadonlySet<number> | null;
}

const PRIMITIVE_TYPES: Record<
  "s" | "u" | "n" | "b" | "i" | "typed" | "vectorValues" | "integerArray",
  CompiledType
> = {
  s: { kind: "s" },
  u: { kind: "u" },
  n: { kind: "n" },
  b: { kind: "b" },
  i: { kind: "i" },
  typed: { kind: "typed" },
  vectorValues: { kind: "vectorValues" },
  integerArray: { kind: "integerArray" },
};
const ARRAY_BIGINT_TYPE: CompiledType = { kind: "array", item: PRIMITIVE_TYPES.i };
const compiledSchemas = new Map<CatalogRecordKind, CompiledSchema>();

function parseTypeSpec(spec: string): CompiledType {
  if (spec.endsWith("?")) return { kind: "nullable", inner: parseTypeSpec(spec.slice(0, -1)) };
  if (spec.startsWith("[")) return { kind: "array", item: parseTypeSpec(spec.slice(1, -1)) };
  if (Object.hasOwn(PRIMITIVE_TYPES, spec))
    return PRIMITIVE_TYPES[spec as keyof typeof PRIMITIVE_TYPES];
  check(Object.hasOwn(CATALOG_RECORD_SCHEMAS, spec), "Unknown catalog schema");
  return { kind: "record", recordKind: spec as CatalogRecordKind };
}

function compileSchema(kind: CatalogRecordKind): CompiledSchema {
  const cached = compiledSchemas.get(kind);
  if (cached !== undefined) return cached;
  const definitions = shape(kind);
  const fields: CompiledField[] = [];
  const fieldNames = new Set<string>();
  const requiredFieldNames: string[] = [];
  for (let id = 1; id <= definitions.length; id++) {
    const spec = definitions[id - 1];
    check(spec !== undefined, "Missing catalog schema");
    const colon = spec.indexOf(":");
    check(colon >= 0, "Invalid catalog schema");
    const name = spec.slice(0, colon);
    const raw = spec.slice(colon + 1);
    // ~! may be absent when unused, but is semantic when present: older readers must refuse it.
    const critical = raw.endsWith("!");
    const typeSpec = critical ? raw.slice(0, -1) : raw;
    const optional = typeSpec.endsWith("~");
    const required = critical || !optional;
    fields.push({
      id,
      idWidth: width(id),
      name,
      type: parseTypeSpec(optional ? typeSpec.slice(0, -1) : typeSpec),
      optional,
      required,
      flags: required ? DURABLE_CODECS.catalogFieldFlags.required : 0,
    });
    fieldNames.add(name);
    if (!optional) requiredFieldNames.push(name);
  }
  const kindId = CATALOG_RECORD_KINDS[kind];
  const reserved = reservedFields[kind];
  const compiled: CompiledSchema = {
    kind,
    kindId,
    headerWidth: width(kindId) + width(grammar.recordVersion),
    fields,
    fieldNames,
    requiredFieldNames,
    reservedIds: reserved === undefined ? null : new Set(reserved.map((entry) => entry.id)),
  };
  compiledSchemas.set(kind, compiled);
  return compiled;
}
const typed = [
  [DURABLE_CODECS.catalogTypedArray.uint8, Uint8Array],
  [DURABLE_CODECS.catalogTypedArray.uint16, Uint16Array],
  [DURABLE_CODECS.catalogTypedArray.int32, Int32Array],
  [DURABLE_CODECS.catalogTypedArray.uint32, Uint32Array],
  [DURABLE_CODECS.catalogTypedArray.float32, Float32Array],
  [DURABLE_CODECS.catalogTypedArray.float64, Float64Array],
  [DURABLE_CODECS.catalogTypedArray.int64, BigInt64Array],
] as const;
const storage = DURABLE_CODECS.catalogStorage;
const little = new Uint8Array(Uint16Array.of(1).buffer)[0] === 1;
function typedTag(value: unknown): number | undefined {
  if (value instanceof Uint8Array) return DURABLE_CODECS.catalogTypedArray.uint8;
  if (value instanceof Uint16Array) return DURABLE_CODECS.catalogTypedArray.uint16;
  if (value instanceof Int32Array) return DURABLE_CODECS.catalogTypedArray.int32;
  if (value instanceof Uint32Array) return DURABLE_CODECS.catalogTypedArray.uint32;
  if (value instanceof Float32Array) return DURABLE_CODECS.catalogTypedArray.float32;
  if (value instanceof Float64Array) return DURABLE_CODECS.catalogTypedArray.float64;
  if (value instanceof BigInt64Array) return DURABLE_CODECS.catalogTypedArray.int64;
  return undefined;
}
function putTyped(out: ByteSink, value: unknown) {
  const tag = typedTag(value);
  check(tag !== undefined && ArrayBuffer.isView(value), "Invalid catalog typed array");
  const array = value as Exclude<ArrayBufferView, DataView> & {
    length: number;
    BYTES_PER_ELEMENT: number;
  };
  out.varuint(tag);
  out.varuint(array.length);
  const raw = new Uint8Array(array.buffer, array.byteOffset, array.byteLength),
    width = array.BYTES_PER_ELEMENT;
  if (little || width === 1) out.raw(raw);
  else
    for (let p = 0; p < raw.length; p += width)
      for (let i = width - 1; i >= 0; i--) out.u8(raw[p + i] ?? 0);
}
function getTyped(input: ByteReader) {
  const tag = uint(input),
    Type = typed.find(([kind]) => kind === tag)?.[1];
  check(Type !== undefined, "Unknown catalog typed array");
  const length = uint(input),
    width = Type.BYTES_PER_ELEMENT;
  check(
    length <= Math.floor((input.bytes.length - input.offset) / width),
    "Truncated catalog typed array",
  );
  const raw = input.raw(length * width).slice();
  if (!little && width > 1)
    for (let p = 0; p < raw.length; p += width) raw.subarray(p, p + width).reverse();
  return new Type(raw.buffer);
}
function emitValue(
  out: ByteSink,
  type: CompiledType,
  value: unknown,
  sizes: readonly number[],
  cursor: { i: number },
  depth: number,
): void {
  check(depth <= 32, "Catalog nesting exceeds its cap");
  switch (type.kind) {
    case "nullable":
      out.u8(value === null ? 0 : 1);
      if (value !== null) emitValue(out, type.inner, value, sizes, cursor, depth + 1);
      return;
    case "array": {
      check(Array.isArray(value), "Invalid catalog array");
      out.varuint(value.length);
      const item = type.item;
      for (const element of value) emitValue(out, item, element, sizes, cursor, depth + 1);
      return;
    }
    case "s":
      check(typeof value === "string", "Invalid catalog string");
      for (let i = 0; i < value.length; i++) {
        const unit = value.charCodeAt(i);
        if (unit >= 0xd800 && unit <= 0xdfff) {
          if (unit <= 0xdbff) {
            const tail = value.charCodeAt(++i);
            check(tail >= 0xdc00 && tail <= 0xdfff, "Invalid catalog UTF16");
          } else {
            check(false, "Invalid catalog UTF16");
          }
        }
      }
      out.string(value);
      return;
    case "u":
      check(
        typeof value === "number" && Number.isSafeInteger(value) && value >= 0,
        "Invalid catalog id/count",
      );
      out.varuint(value);
      return;
    case "n":
      check(typeof value === "number" && Number.isSafeInteger(value), "Invalid catalog integer");
      out.f64(value);
      return;
    case "b":
      check(typeof value === "boolean", "Invalid catalog boolean");
      out.u8(value ? 1 : 0);
      return;
    case "i":
      check(typeof value === "bigint", "Invalid catalog bigint");
      out.bigint(value);
      return;
    case "typed":
      putTyped(out, value);
      return;
    case "vectorValues":
      if (ArrayBuffer.isView(value)) {
        out.u8(storage.typed);
        putTyped(out, value);
      } else {
        out.u8(storage.expanded);
        emitRecord(out, compileSchema("integerValues"), value, sizes, cursor, depth + 1);
      }
      return;
    case "integerArray":
      if (Array.isArray(value)) {
        out.u8(storage.expanded);
        emitValue(out, ARRAY_BIGINT_TYPE, value, sizes, cursor, depth + 1);
      } else {
        out.u8(storage.typed);
        putTyped(out, value);
      }
      return;
    case "record":
      emitRecord(out, compileSchema(type.recordKind), value, sizes, cursor, depth + 1);
      return;
  }
}
function get(
  input: ByteReader,
  type: CompiledType,
  depth: number,
  mode: CatalogDecodeMode,
): unknown {
  check(depth <= 32, "Catalog nesting exceeds its cap");
  switch (type.kind) {
    case "nullable": {
      const flag = input.u8();
      check(flag <= 1, "Invalid catalog null flag");
      return flag === 0 ? null : get(input, type.inner, depth + 1, mode);
    }
    case "array": {
      const count = uint(input);
      check(count <= input.bytes.length - input.offset, "Catalog array count exceeds bytes");
      const result: unknown[] = [];
      const item = type.item;
      for (let i = 0; i < count; i++) result.push(get(input, item, depth + 1, mode));
      return result;
    }
    case "s":
      try {
        return decoder.decode(input.raw(uint(input)));
      } catch (error) {
        throw new StoreCorruptionError(`Invalid catalog UTF8: ${String(error)}`);
      }
    case "u":
      return uint(input);
    case "n": {
      const n = input.f64();
      check(Number.isSafeInteger(n), "Invalid catalog integer");
      return n;
    }
    case "b": {
      const b = input.u8();
      check(b <= 1, "Invalid catalog boolean");
      return b === 1;
    }
    case "i": {
      const s = get(input, PRIMITIVE_TYPES.s, depth + 1, mode);
      check(
        typeof s === "string" && /^(?:0|-[1-9]\d*|[1-9]\d*)$/u.test(s),
        "Noncanonical catalog bigint",
      );
      return BigInt(s);
    }
    case "typed":
      return getTyped(input);
    case "vectorValues": {
      const tag = input.u8();
      check(tag === storage.typed || tag === storage.expanded, "Unknown catalog vector storage");
      return tag === storage.typed
        ? getTyped(input)
        : readRecord(input, compileSchema("integerValues"), depth + 1, mode);
    }
    case "integerArray": {
      const tag = input.u8();
      check(tag === storage.typed || tag === storage.expanded, "Unknown catalog vector storage");
      return tag === storage.typed
        ? getTyped(input)
        : get(input, ARRAY_BIGINT_TYPE, depth + 1, mode);
    }
    case "record":
      return readRecord(input, compileSchema(type.recordKind), depth + 1, mode);
  }
}
function width(value: number): number {
  check(Number.isSafeInteger(value) && value >= 0, "Invalid catalog size");
  if (value < 128) return 1;
  let size = 1;
  while (value >= 128) {
    value = Math.floor(value / 128);
    size++;
  }
  return size;
}
function typedSize(value: unknown): number {
  const tag = typedTag(value);
  check(tag !== undefined && ArrayBuffer.isView(value), "Invalid catalog typed array");
  const array = value as ArrayBufferView & { length: number };
  return width(tag) + width(array.length) + array.byteLength;
}
function measureValue(
  type: CompiledType,
  value: unknown,
  depth: number,
  sizes: number[] | null,
): number {
  check(depth <= 32, "Catalog nesting exceeds its cap");
  switch (type.kind) {
    case "nullable":
      return 1 + (value === null ? 0 : measureValue(type.inner, value, depth + 1, sizes));
    case "array": {
      check(Array.isArray(value), "Invalid catalog array");
      let total = width(value.length);
      const item = type.item;
      for (const element of value) total += measureValue(item, element, depth + 1, sizes);
      return total;
    }
    case "s": {
      check(typeof value === "string", "Invalid catalog string");
      const len = utf8Length(value);
      return width(len) + len;
    }
    case "u":
      check(typeof value === "number", "Invalid catalog id/count");
      return width(value);
    case "n":
      check(typeof value === "number" && Number.isSafeInteger(value), "Invalid catalog integer");
      return 8;
    case "b":
      check(typeof value === "boolean", "Invalid catalog boolean");
      return 1;
    case "i": {
      check(typeof value === "bigint", "Invalid catalog bigint");
      const n = value.toString().length;
      return width(n) + n;
    }
    case "typed":
      return typedSize(value);
    case "vectorValues":
      return (
        1 +
        (ArrayBuffer.isView(value)
          ? typedSize(value)
          : measureRecord(compileSchema("integerValues"), value, depth + 1, sizes))
      );
    case "integerArray":
      return (
        1 +
        (Array.isArray(value)
          ? measureValue(ARRAY_BIGINT_TYPE, value, depth + 1, sizes)
          : typedSize(value))
      );
    case "record":
      return measureRecord(compileSchema(type.recordKind), value, depth + 1, sizes);
  }
}
function measureRecord(
  schema: CompiledSchema,
  value: unknown,
  depth: number,
  sizes: number[] | null,
): number {
  check(depth <= 32, "Catalog nesting exceeds its cap");
  check(
    typeof value === "object" && value !== null && !Array.isArray(value),
    "Invalid catalog record",
  );
  requireWritableCatalog(value);
  const record = value as RecordValue;
  const fieldNames = schema.fieldNames;
  for (const key in record)
    if (Object.hasOwn(record, key))
      check(fieldNames.has(key), `Unknown writer catalog field ${key}`);
  const bodySlot = sizes === null ? -1 : sizes.length;
  if (sizes !== null) sizes.push(0);
  let bodyBytes = 0;
  for (const f of schema.fields) {
    const v = record[f.name];
    if (v === undefined) {
      check(f.optional, `Missing catalog field ${f.name}`);
      continue;
    }
    const valSlot = sizes === null ? -1 : sizes.length;
    if (sizes !== null) sizes.push(0);
    const n = measureValue(f.type, v, depth + 1, sizes);
    if (sizes !== null) sizes[valSlot] = n;
    bodyBytes += f.idWidth + 1 + width(n) + n;
  }
  if (sizes !== null) sizes[bodySlot] = bodyBytes;
  return schema.headerWidth + width(bodyBytes) + bodyBytes;
}
function emitRecord(
  out: ByteSink,
  schema: CompiledSchema,
  value: unknown,
  sizes: readonly number[],
  cursor: { i: number },
  depth: number,
): void {
  const record = value as RecordValue;
  const size = sizes[cursor.i++];
  check(size !== undefined, "Catalog measured/emitted size differs");
  out.varuint(schema.kindId);
  out.varuint(grammar.recordVersion);
  out.varuint(size);
  for (const f of schema.fields) {
    const v = record[f.name];
    if (v === undefined) continue;
    const n = sizes[cursor.i++];
    check(n !== undefined, "Catalog measured/emitted size differs");
    out.varuint(f.id);
    out.u8(f.flags);
    out.varuint(n);
    emitValue(out, f.type, v, sizes, cursor, depth + 1);
  }
}
/** The shared writer reserves eight bytes per varuint; an exact-size owner reserves its actual width. */
class RecordWriter extends ByteWriter {
  override varuint(value: number): void {
    this.ensure(width(value));
    while (value >= 128) {
      this.bytes[this.length++] = (value % 128) | 128;
      value = Math.floor(value / 128);
    }
    this.bytes[this.length++] = value;
  }
}
/**
 * Preflight sizes before allocating once; nested records write directly into that owner.
 * `sizes` is a transient flat DFS array (one integer per nested record and present field,
 * bounded by the 4 MiB record cap — each field encodes at least 4 wire bytes, so at most ~1M
 * entries even in the pathological worst case, and typically < 200 entries).
 */
export function encodeCatalogRecord(
  kind: CatalogRecordKind,
  value: unknown,
  allocator?: BufferAllocator,
  prefix?: Uint8Array,
  maxRecordBytes?: number,
  limitMessage?: string,
): { bytes: Uint8Array; close(): void } {
  const schema = compileSchema(kind);
  const sizes: number[] = [];
  const recordBytes = measureRecord(schema, value, 0, sizes);
  if (maxRecordBytes !== undefined)
    check(recordBytes <= maxRecordBytes, limitMessage ?? "Catalog record exceeds its limit");
  const size = recordBytes + (prefix?.length ?? 0),
    out = new RecordWriter(size, allocator, size);
  try {
    if (prefix) out.raw(prefix);
    const cursor = { i: 0 };
    emitRecord(out, schema, value, sizes, cursor, 0);
    check(
      out.length === size && cursor.i === sizes.length,
      "Catalog measured/emitted size differs",
    );
    return { bytes: bytes(out), close: () => free(out) };
  } catch (error) {
    free(out);
    throw error;
  }
}
function readRecord(
  input: ByteReader,
  schema: CompiledSchema,
  depth: number,
  mode: CatalogDecodeMode,
): RecordValue {
  const id = uint(input),
    version = uint(input);
  if (id !== schema.kindId || version !== grammar.recordVersion)
    throw new UnsupportedCatalogError(`record ${String(id)} version ${String(version)}`);
  const body = new ByteReader(input.raw(uint(input))),
    fields = schema.fields,
    result: RecordValue = {};
  let previous = 0;
  while (!body.done) {
    const fieldId = uint(body),
      flags = body.u8();
    check(
      (flags & ~DURABLE_CODECS.catalogFieldFlags.knownMask) === 0,
      "Reserved catalog field flags",
    );
    const required = (flags & DURABLE_CODECS.catalogFieldFlags.required) !== 0;
    check(fieldId > previous, "Duplicate/out-of-order catalog field");
    previous = fieldId;
    const payload = new ByteReader(body.raw(uint(body))),
      f = fields[fieldId - 1];
    if (f === undefined) {
      if (schema.reservedIds?.has(fieldId))
        throw new UnsupportedCatalogError(`reserved field ${String(fieldId)} in ${schema.kind}`);
      if (required || mode !== "read")
        throw new UnsupportedCatalogError(`field ${String(fieldId)} in ${schema.kind}`);
      continue;
    }
    check(required === f.required, "Invalid catalog field requirement flag");
    result[f.name] = get(payload, f.type, depth + 1, mode);
    payload.end();
  }
  for (const name of schema.requiredFieldNames)
    check(Object.hasOwn(result, name), `Missing catalog field ${name}`);
  return mode === "read" ? catalogInspection(result) : result;
}
export function decodeCatalogRecord(
  kind: CatalogRecordKind,
  source: Uint8Array,
  mode: CatalogDecodeMode = "write",
): unknown {
  const reader = new ByteReader(source),
    value = readRecord(reader, compileSchema(kind), 0, mode);
  reader.end();
  return value;
}

/** Consume one record from a larger logical stream, without copying its enclosing bytes. */
export function readCatalogRecord(
  kind: CatalogRecordKind,
  input: ByteReader,
  mode: CatalogDecodeMode = "write",
): unknown {
  return readRecord(input, compileSchema(kind), 0, mode);
}

/** A schema walk measures the wire before the caller admits its output allocation. */
export function catalogRecordSize(kind: CatalogRecordKind, value: unknown): number {
  return measureRecord(compileSchema(kind), value, 0, null);
}

/** Emit into a pre-admitted window without materializing a second catalog buffer. */
export function writeCatalogRecord(
  out: ByteSink,
  kind: CatalogRecordKind,
  value: unknown,
  maxRecordBytes?: number,
  limitMessage?: string,
  beforeEmit?: () => void,
): void {
  const schema = compileSchema(kind);
  const sizes: number[] = [];
  const recordBytes = measureRecord(schema, value, 0, sizes);
  if (maxRecordBytes !== undefined)
    check(recordBytes <= maxRecordBytes, limitMessage ?? "Catalog record exceeds its limit");
  beforeEmit?.();
  const start = out.length;
  const cursor = { i: 0 };
  emitRecord(out, schema, value, sizes, cursor, 0);
  check(
    out.length - start === recordBytes && cursor.i === sizes.length,
    "Catalog measured/emitted size differs",
  );
}
