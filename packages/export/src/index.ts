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

/** Whether a frame's columns are the stream's, by name in order, without a per-frame name list. */
function sameColumns(
  names: readonly string[],
  columns: ReadonlyArray<{ readonly name: string }>,
): boolean {
  if (names.length !== columns.length) return false;
  for (let index = 0; index < names.length; index += 1) {
    if (names[index] !== columns[index]?.name) return false;
  }
  return true;
}

/** Two lowercase hex digits per byte value, built once. */
const HEX_BYTES: readonly string[] = Array.from({ length: 256 }, (_, byte) =>
  byte.toString(16).padStart(2, "0"),
);

function byteaHex(value: Uint8Array): string {
  let text = "\\x";
  for (const byte of value) text += HEX_BYTES[byte] ?? "";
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
  return jsonValue(raw, new Set(), true);
}

/** Matches any character that forces a CSV field into quotes: the delimiter, a quote, CR or LF. */
function csvSpecials(delimiter: string): RegExp {
  return new RegExp(`[${delimiter.replace(/[\\\]^-]/gu, "\\$&")}"\r\n]`, "u");
}

/** Fast CSV field quoting: avoids `/u` regex execution on plain values without delimiter/quote/CR/LF. */
function csvField(value: string, delimiter: string, specials: RegExp): string {
  if (value.length === 0) return value;
  if (delimiter.length === 1) {
    const d = delimiter.charCodeAt(0);
    for (let i = 0; i < value.length; i++) {
      const c = value.charCodeAt(i);
      if (c === d || c === 34 || c === 10 || c === 13) {
        return `"${value.replaceAll('"', '""')}"`;
      }
    }
    return value;
  }
  return specials.test(value) ? `"${value.replaceAll('"', '""')}"` : value;
}

/** Whether a plain scalar (number/bigint/boolean/null) can never contain the delimiter/quote/CR/LF. */
function safePlainDelimiter(delimiter: string): boolean {
  return delimiter === "," || delimiter === ";" || delimiter === "\t" || delimiter === "|";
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

/** The cycle guard for a scalar: never read or written, because a scalar has no items. */
const EMPTY_ACTIVE = new Set<readonly unknown[]>();

function jsonScalar(value: Value | Date | undefined): string {
  // Every scalar answered here: only an array (or an object) needs the cycle guard's set.
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "number" && Number.isFinite(value)) {
    return Object.is(value, -0) ? "-0" : String(value);
  }
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean") return value ? "true" : "false";
  if (typeof value === "bigint") return value.toString();
  if (value instanceof Date || value instanceof Uint8Array) return jsonValue(value, EMPTY_ACTIVE);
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

/**
 * The stream over a cursor opened on the first `pull`, not when the stream is made: a stream
 * that is never read (or is cancelled first) starts no query.
 */
function textStream(
  open: () => CursorWithColumns,
  encode: (batch: ExportCursorFrame) => string,
  onEmptyEnd?: (columns: readonly string[]) => string,
  signal?: AbortSignal,
): ReadableStream<Uint8Array> {
  let finished = false;
  let sawBatch = false;
  let iterator: CursorWithColumns | undefined;
  const isFinished = (): boolean => finished;
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        if (isFinished()) return;
        try {
          signal?.throwIfAborted();
          iterator ??= open();
          for (;;) {
            signal?.throwIfAborted();
            const next = await iterator.next();
            if (isFinished()) return;
            signal?.throwIfAborted();
            if (next.done) {
              if (!sawBatch && onEmptyEnd !== undefined && iterator.columns !== undefined) {
                const resolved = await iterator.columns;
                if (isFinished()) return;
                signal?.throwIfAborted();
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
            await iterator?.return?.();
          } catch {
            // Preserve the serialization/read error that made the stream fail.
          }
          controller.error(error);
        }
      },
      async cancel() {
        if (isFinished()) return;
        finished = true;
        await iterator?.return?.();
      },
    },
    // No chunk is pulled ahead of a read: the first `pull`, and so the query, waits for the reader.
    { highWaterMark: 0 },
  );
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
  const safeDelim = safePlainDelimiter(delimiter);
  const quotedNull = csvField(nullValue, delimiter, specials);
  const cellText = (raw: unknown): string => {
    if (raw === null || raw === undefined) return quotedNull;
    if (typeof raw === "number") {
      const s = Object.is(raw, -0) ? "-0" : String(raw);
      return safeDelim ? s : csvField(s, delimiter, specials);
    }
    if (typeof raw === "string") return csvField(raw, delimiter, specials);
    if (typeof raw === "boolean") {
      const s = raw ? "true" : "false";
      return safeDelim ? s : csvField(s, delimiter, specials);
    }
    if (typeof raw === "bigint") {
      const s = raw.toString();
      return safeDelim ? s : csvField(s, delimiter, specials);
    }
    return csvField(csvScalar(raw as Value, nullValue), delimiter, specials);
  };
  let columns: readonly string[] | undefined;
  let headerPending = includeHeader;
  return textStream(
    () => openExportCursor(source, sql, options),
    (batch) => {
      if (columns === undefined) columns = batch.columns.map((col) => col.name);
      else if (!sameColumns(columns, batch.columns)) {
        throw new Error("Query cursor columns changed");
      }
      let text = "";
      const width = columns.length;
      if (headerPending) {
        headerPending = false;
        // No columns, no header: an empty header line would read as one empty record.
        if (width > 0) {
          let first = true;
          for (const column of columns) {
            if (!first) text += delimiter;
            first = false;
            text += csvField(column, delimiter, specials);
          }
          text += newline;
        }
      }
      const fastBatch = batch as ExportCursorFrame & Partial<Pick<Result, "rowCount" | "values">>;
      if (typeof fastBatch.values === "function" && typeof fastBatch.rowCount === "number") {
        const valuesFn = fastBatch.values.bind(fastBatch);
        const colValues: ReadonlyArray<readonly Value[]> = Array.from({ length: width }, (_, c) =>
          valuesFn(c),
        );
        const rows = fastBatch.rowCount;
        for (let r = 0; r < rows; r += 1) {
          for (let index = 0; index < width; index += 1) {
            if (index > 0) text += delimiter;
            text += cellText(colValues[index]?.[r]);
          }
          text += newline;
        }
      } else {
        for (const tuple of batch.tuples()) {
          for (let index = 0; index < width; index += 1) {
            if (index > 0) text += delimiter;
            text += cellText(tuple[index]);
          }
          text += newline;
        }
      }
      return text;
    },
    includeHeader
      ? (names) =>
          names.length === 0
            ? ""
            : `${names.map((name) => csvField(name, delimiter, specials)).join(delimiter)}${newline}`
      : undefined,
    options.signal,
  );
}

/** Stream one SQL query as newline-delimited JSON with exact finite SQL scalar values. */
export function streamNdjson(
  source: QueryCursorSource,
  sql: string,
  options: NdjsonStreamOptions = {},
): ReadableStream<Uint8Array> {
  let columns: readonly string[] | undefined;
  let fields: readonly JsonField[] = [];
  return textStream(
    () => openExportCursor(source, sql, options),
    (batch) => {
      if (columns === undefined) {
        columns = batch.columns.map((col) => col.name);
        fields = jsonFields(columns);
      } else if (!sameColumns(columns, batch.columns)) {
        throw new Error("Query cursor columns changed");
      }
      let text = "";
      for (const tuple of batch.tuples()) text += `${jsonTuple(fields, tuple)}\n`;
      return text;
    },
    undefined,
    options.signal,
  );
}
