import type { CursorOptions, Param, Result, Value } from "@minnowdb/core";
import { dateIsoString, dateMilliseconds } from "./date-value.js";

export type ExportCursorFrame = Pick<Result, "columns" | "tuples">;

/** Structural source implemented by both `MinnowDatabase` and `MinnowDatabaseClient`. */
export interface QueryCursorSource {
  cursor(
    sql: string,
    params?: readonly Param[],
    options?: CursorOptions,
  ): AsyncIterableIterator<ExportCursorFrame>;
}

export interface ExportCursorOptions extends CursorOptions {
  /** Positional query parameters (`$1`, `$2`, ...). */
  readonly params?: readonly Param[];
  /** Alias for `frameRows`: target number of rows per streamed cursor frame. */
  readonly batchSize?: number;
}

export interface CsvStreamOptions extends ExportCursorOptions {
  /** Include a column-name row. Defaults to true. */
  readonly header?: boolean;
  /** One-character field separator. Defaults to a comma. */
  readonly delimiter?: string;
  /** Record separator. Defaults to CRLF for RFC-compatible CSV. */
  readonly newline?: "\n" | "\r\n";
  /** Text emitted for SQL NULL. Defaults to the empty field. */
  readonly nullValue?: string;
}

export type NdjsonStreamOptions = ExportCursorOptions;

const encoder = new TextEncoder();

function isSingleCodePoint(value: string): boolean {
  const codePoints = value[Symbol.iterator]();
  return codePoints.next().done !== true && codePoints.next().done === true;
}

function sameColumns(left: readonly string[], right: readonly string[]): boolean {
  return left.length === right.length && left.every((name, index) => name === right[index]);
}

const hexDigits = "0123456789abcdef";

function byteaHex(value: Uint8Array): string {
  let text = "\\x";
  for (const byte of value) {
    text += (hexDigits[byte >> 4] ?? "") + (hexDigits[byte & 15] ?? "");
  }
  return text;
}

function csvScalar(value: Value | Date | undefined, nullValue: string): string {
  const raw: unknown = value;
  if (typeof raw === "string") return raw;
  if (raw === null || raw === undefined) return nullValue;
  if (typeof raw === "boolean") return raw ? "true" : "false";
  if (typeof raw === "number") return Object.is(raw, -0) ? "-0" : String(raw);
  if (typeof raw === "bigint") return raw.toString();
  if (raw instanceof Date) {
    if (!Number.isFinite(dateMilliseconds(raw))) {
      throw new RangeError("Cannot export an invalid Date");
    }
    return dateIsoString(raw);
  }
  if (raw instanceof Uint8Array) return byteaHex(raw);
  if (Array.isArray(raw)) return jsonValue(raw, new Set(), true);
  return jsonValue(raw, new Set(), true);
}

/** Matches any character that forces a CSV field into quotes: the delimiter, a quote, CR or LF. */
function csvSpecials(delimiter: string): RegExp {
  return new RegExp(`[${delimiter.replace(/[\\\]^-]/gu, "\\$&")}"\r\n]`, "u");
}

function csvField(value: string, specials: RegExp): string {
  return specials.test(value) ? `"${value.replaceAll('"', '""')}"` : value;
}

/** JSON number tokens keep bigint's exact decimal text; no intermediate Number conversion. */
function jsonValue(
  value: unknown,
  active: Set<readonly unknown[]>,
  allowNonFinite = false,
): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint") return value.toString();
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      if (allowNonFinite) return JSON.stringify(String(value));
      throw new RangeError("NDJSON cannot represent NaN or an infinite number");
    }
    return Object.is(value, -0) ? "-0" : String(value);
  }
  if (value instanceof Date) {
    if (!Number.isFinite(dateMilliseconds(value))) {
      throw new RangeError("Cannot export an invalid Date");
    }
    return JSON.stringify(dateIsoString(value));
  }
  if (value instanceof Uint8Array) return JSON.stringify(byteaHex(value));
  if (Array.isArray(value)) {
    if (active.has(value)) throw new TypeError("Cannot export a cyclic SQL array");
    active.add(value);
    try {
      return `[${value.map((item) => jsonValue(item ?? null, active, allowNonFinite)).join(",")}]`;
    } finally {
      active.delete(value);
    }
  }
  return JSON.stringify(value);
}

function jsonScalar(value: Value | Date | undefined): string {
  // The common scalars first: only arrays need the cycle guard's set.
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "number" && Number.isFinite(value)) {
    return Object.is(value, -0) ? "-0" : String(value);
  }
  return jsonValue(value, new Set());
}

function uniqueColumnEntries(columns: readonly string[]): ReadonlyArray<readonly [string, number]> {
  const last = new Map<string, number>();
  columns.forEach((name, index) => {
    last.set(name, index);
  });
  return [...last];
}

/** `"name":` per output field, quoted once per stream, with the tuple index it reads. */
interface JsonField {
  readonly prefix: string;
  readonly index: number;
}

function jsonFields(columns: readonly string[]): readonly JsonField[] {
  return uniqueColumnEntries(columns).map(([name, index], position) => ({
    prefix: `${position === 0 ? "" : ","}${JSON.stringify(name)}:`,
    index,
  }));
}

function jsonTuple(fields: readonly JsonField[], tuple: readonly Value[]): string {
  let text = "{";
  for (const field of fields) text += field.prefix + jsonScalar(tuple[field.index] ?? null);
  return `${text}}`;
}

function openExportCursor(
  source: QueryCursorSource,
  sql: string,
  options: ExportCursorOptions,
): AsyncIterableIterator<ExportCursorFrame> {
  const frameRows = options.frameRows ?? options.batchSize;
  const cursorOptions: CursorOptions = {
    ...(options.signal === undefined ? {} : { signal: options.signal }),
    ...(frameRows === undefined ? {} : { frameRows }),
    ...(options.prefetchBytes === undefined ? {} : { prefetchBytes: options.prefetchBytes }),
  };
  return source.cursor(sql, options.params, cursorOptions);
}

type CursorWithColumns = AsyncIterableIterator<ExportCursorFrame> & {
  readonly columns?: Promise<ReadonlyArray<{ readonly name: string }>>;
};

function textStream(
  iterator: CursorWithColumns,
  encode: (batch: ExportCursorFrame) => string,
  onEmptyEnd?: (columns: readonly string[]) => string,
): ReadableStream<Uint8Array> {
  let finished = false;
  let sawBatch = false;
  const isFinished = (): boolean => finished;
  return new ReadableStream<Uint8Array>({
    async pull(controller) {
      if (isFinished()) return;
      try {
        for (;;) {
          const next = await iterator.next();
          if (isFinished()) return;
          if (next.done) {
            if (!sawBatch && onEmptyEnd !== undefined && iterator.columns !== undefined) {
              const resolved = await iterator.columns;
              if (isFinished()) return;
              const trailing = onEmptyEnd(resolved.map((col) => col.name));
              if (trailing.length > 0) controller.enqueue(encoder.encode(trailing));
            }
            finished = true;
            controller.close();
            return;
          }
          sawBatch = true;
          const encoded = encode(next.value);
          if (encoded.length === 0) continue;
          controller.enqueue(encoder.encode(encoded));
          return;
        }
      } catch (error) {
        if (isFinished()) return;
        finished = true;
        try {
          await iterator.return?.();
        } catch {
          // Preserve the serialization/read error that made the stream fail.
        }
        controller.error(error);
      }
    },
    async cancel() {
      if (isFinished()) return;
      finished = true;
      await iterator.return?.();
    },
  });
}

/** Stream one SQL query as CSV without accumulating the complete result or output text. */
export function streamCsv(
  source: QueryCursorSource,
  sql: string,
  options: CsvStreamOptions = {},
): ReadableStream<Uint8Array> {
  const delimiterInput: unknown = options.delimiter;
  const delimiter = delimiterInput === undefined ? "," : delimiterInput;
  if (
    typeof delimiter !== "string" ||
    !isSingleCodePoint(delimiter) ||
    delimiter === '"' ||
    delimiter === "\r" ||
    delimiter === "\n"
  ) {
    throw new RangeError("CSV delimiter must be one character other than a quote or newline");
  }
  const newlineOption: unknown = options.newline;
  const newlineInput = newlineOption === undefined ? "\r\n" : newlineOption;
  if (newlineInput !== "\n" && newlineInput !== "\r\n") {
    throw new RangeError("CSV newline must be LF or CRLF");
  }
  const newline = newlineInput;
  const nullValueInput: unknown = options.nullValue;
  const nullValue = nullValueInput === undefined ? "" : nullValueInput;
  if (typeof nullValue !== "string") throw new TypeError("CSV nullValue must be a string");
  if (options.header !== undefined && typeof options.header !== "boolean") {
    throw new TypeError("CSV header must be a boolean");
  }
  const includeHeader = options.header !== false;
  const specials = csvSpecials(delimiter);
  const iterator = openExportCursor(source, sql, options);
  let columns: readonly string[] | undefined;
  let headerPending = includeHeader;
  return textStream(
    iterator,
    (batch) => {
      const names = batch.columns.map((col) => col.name);
      if (columns === undefined) columns = names;
      else if (!sameColumns(columns, names)) throw new Error("Query cursor columns changed");
      const records: string[] = [];
      if (headerPending) {
        headerPending = false;
        records.push(columns.map((name) => csvField(name, specials)).join(delimiter));
      }
      const width = columns.length;
      for (const tuple of batch.tuples()) {
        let record = "";
        for (let index = 0; index < width; index += 1) {
          if (index > 0) record += delimiter;
          record += csvField(csvScalar(tuple[index] ?? null, nullValue), specials);
        }
        records.push(record);
      }
      return records.length === 0 ? "" : `${records.join(newline)}${newline}`;
    },
    includeHeader
      ? (names) =>
          names.length === 0
            ? ""
            : `${names.map((name) => csvField(name, specials)).join(delimiter)}${newline}`
      : undefined,
  );
}

/** Stream one SQL query as newline-delimited JSON with exact finite SQL scalar values. */
export function streamNdjson(
  source: QueryCursorSource,
  sql: string,
  options: NdjsonStreamOptions = {},
): ReadableStream<Uint8Array> {
  const iterator = openExportCursor(source, sql, options);
  let columns: readonly string[] | undefined;
  let fields: readonly JsonField[] = [];
  return textStream(iterator, (batch) => {
    const names = batch.columns.map((col) => col.name);
    if (columns === undefined) {
      columns = names;
      fields = jsonFields(names);
    } else if (!sameColumns(columns, names)) {
      throw new Error("Query cursor columns changed");
    }
    let text = "";
    for (const tuple of batch.tuples()) text += `${jsonTuple(fields, tuple)}\n`;
    return text;
  });
}
