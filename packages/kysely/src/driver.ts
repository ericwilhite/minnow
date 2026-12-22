import { parseJson } from "@minnowdb/core/json";
import type { MinnowSqlDriver, Result, ResultColumn, SqlExecutor, Value } from "@minnowdb/core";
import {
  IdentifierNode,
  RawNode,
  SelectQueryNode,
  createQueryId,
  type CompiledQuery,
  type DatabaseConnection,
  type Driver,
  type AbortableOperationOptions,
  type QueryCompiler,
  type QueryResult,
  type TransactionSettings,
} from "kysely";
import { kyselyQueryValues } from "./query-values.js";

export interface MinnowResultDecoding {
  /** Convert exact NUMERIC text to JavaScript numbers. This may lose decimal precision. */
  readonly numeric?: "number";
  /** Parse JSON and JSONB text into JavaScript arrays, objects, and scalar values. */
  readonly json?: "parse";
}

function buildDecoders(
  columns: readonly ResultColumn[],
  decoding: MinnowResultDecoding,
): Array<((value: Value | undefined) => unknown) | undefined> {
  return columns.map((column) => {
    if (column.type.kind === "decimal" && decoding.numeric === "number") {
      return (value: Value | undefined): unknown => {
        if (value === null || value === undefined) return value;
        if (typeof value !== "string" && typeof value !== "bigint") return value;
        const decoded = Number(value);
        if (!Number.isFinite(decoded)) {
          throw new RangeError(
            `NUMERIC result cannot be represented as a finite number: ${String(value)}`,
          );
        }
        return decoded;
      };
    }
    if (column.type.kind === "json" && decoding.json === "parse") {
      return (value: Value | undefined): unknown => {
        if (value === null || value === undefined) return value;
        if (typeof value !== "string") return value;
        return parseJson(value);
      };
    }
    return undefined;
  });
}

/** An own enumerable data property, as an object literal makes it. Assignment is that for every
 * name but `__proto__`, whose assignment would set the prototype instead. */
function setField(row: Record<string, unknown>, name: string, value: unknown): void {
  if (name === "__proto__") {
    Object.defineProperty(row, name, {
      value,
      enumerable: true,
      configurable: true,
      writable: true,
    });
  } else {
    row[name] = value;
  }
}

/** Rows as the dialect hands them to Kysely: domain values decoded per `resultDecoding`. */
export function decodedRows<R>(
  rows: ReadonlyArray<Record<string, Value>>,
  columns: readonly ResultColumn[],
  decoding: MinnowResultDecoding,
): R[] {
  if (decoding.numeric === undefined && decoding.json === undefined) {
    return rows as unknown as R[];
  }
  const decoders = buildDecoders(columns, decoding);
  if (decoders.every((decoder) => decoder === undefined)) return rows as unknown as R[];
  // Last column wins when duplicate names share one row object.
  const lastByName = new Map<string, number>();
  columns.forEach((column, index) => {
    lastByName.set(column.name, index);
  });
  return rows.map((row) => {
    let decoded: Record<string, unknown> = row;
    for (const [name, index] of lastByName) {
      const decode = decoders[index];
      if (decode === undefined) continue;
      const before = Object.prototype.hasOwnProperty.call(row, name) ? row[name] : undefined;
      const after = decode(before);
      if (after === before) continue;
      if (decoded === row) decoded = { ...row };
      setField(decoded, name, after);
    }
    return decoded as R;
  });
}

export function decodeResultRows<R>(result: Result, decoding: MinnowResultDecoding): R[] {
  if (decoding.numeric === undefined && decoding.json === undefined) {
    return result.rows() as unknown as R[];
  }
  const decoders = buildDecoders(result.columns, decoding);
  if (decoders.every((decoder) => decoder === undefined)) {
    return result.rows() as unknown as R[];
  }
  const width = result.columns.length;
  const names = result.columns.map((column) => column.name);
  // Checked once per result, not per cell: only a `__proto__` column needs `setField`.
  const plainNames = !names.includes("__proto__");
  const rowCount = result.rowCount;
  const columns = new Array<readonly Value[]>(width);
  for (let c = 0; c < width; c++) {
    const raw = result.values(c);
    const decode = decoders[c];
    if (decode === undefined) {
      columns[c] = raw;
    } else {
      const decoded = new Array<unknown>(rowCount);
      for (let r = 0; r < rowCount; r++) decoded[r] = decode(raw[r] ?? null);
      columns[c] = decoded as readonly Value[];
    }
  }
  const out = new Array<R>(rowCount);
  for (let r = 0; r < rowCount; r++) {
    const row: Record<string, unknown> = {};
    for (let c = 0; c < width; c++) {
      const name = names[c] ?? "";
      const val = columns[c]?.[r] ?? null;
      if (plainNames) row[name] = val;
      else setField(row, name, val);
    }
    out[r] = row as R;
  }
  return out;
}

/**
 * Whether a raw SQL text (Kysely's `sql` template) is a plain read that a cursor may stream: its
 * first keyword is SELECT, VALUES, TABLE or WITH, and no word in it could make it write or call a
 * sequence (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `INTO`, `NEXTVAL`, `SETVAL`, and the rest of
 * DDL and transaction control never start a read). Conservative: a read that merely mentions
 * such a word (a string literal, `FOR UPDATE`) is buffered as before, never refused.
 */
export function isStreamableRawSql(text: string): boolean {
  let i = 0;
  for (;;) {
    while (i < text.length && /[\s(]/u.test(text.charAt(i))) i++;
    if (text.startsWith("--", i)) {
      const end = text.indexOf("\n", i);
      if (end < 0) return false;
      i = end + 1;
    } else if (text.startsWith("/*", i)) {
      const end = text.indexOf("*/", i + 2);
      if (end < 0) return false;
      i = end + 2;
    } else break;
  }
  const first = /^[A-Za-z]+/u.exec(text.slice(i, i + 16))?.[0]?.toLowerCase();
  if (first !== "select" && first !== "values" && first !== "with" && first !== "table")
    return false;
  return !/\b(?:insert|update|delete|merge|into|nextval|setval|lock|copy|call|do)\b/iu.test(text);
}

/** Whether `streamQuery` reads `query` through a cursor rather than buffering its result. */
export function streamsThroughCursor(query: CompiledQuery): boolean {
  if (SelectQueryNode.is(query.query)) return true;
  return RawNode.is(query.query) && isStreamableRawSql(query.sql);
}

interface Deferred<T> {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
}

function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

const rollbackSentinel = new Error("minnow kysely rollback");

/**
 * A transaction a connection began: `ended` once `finish` (or `release`) ended it, which may be
 * before its BEGIN completed; it is then never handed out.
 */
interface ActiveTransaction {
  readonly end: Deferred<"commit" | "rollback">;
  settled: Promise<void>;
  ended: boolean;
}

class MinnowAcquiredConnection implements DatabaseConnection {
  readonly #driver: MinnowSqlDriver;
  readonly #resultDecoding: MinnowResultDecoding;
  #executor: MinnowSqlDriver | SqlExecutor;
  #transaction: ActiveTransaction | null = null;
  #settling: Promise<void> | null = null;
  #release: (() => void) | undefined;

  constructor(driver: MinnowSqlDriver, resultDecoding: MinnowResultDecoding, release: () => void) {
    this.#driver = driver;
    this.#resultDecoding = resultDecoding;
    this.#executor = driver;
    this.#release = release;
  }

  #checkOpen(): void {
    if (this.#release === undefined) throw new TypeError("Connection already released");
  }

  async executeQuery<R>(
    compiledQuery: CompiledQuery,
    options?: AbortableOperationOptions,
  ): Promise<QueryResult<R>> {
    this.#checkOpen();
    const result = await this.#executor.execute(
      compiledQuery.sql,
      kyselyQueryValues(compiledQuery.parameters),
      options?.signal === undefined ? undefined : { signal: options.signal },
    );
    const rows = decodeResultRows<R>(result, this.#resultDecoding);
    return {
      rows,
      ...(result.affectedRows === null ? {} : { numAffectedRows: BigInt(result.affectedRows) }),
    };
  }

  async *streamQuery<R>(
    compiledQuery: CompiledQuery,
    chunkSize: number,
    options?: AbortableOperationOptions,
  ): AsyncIterableIterator<QueryResult<R>> {
    this.#checkOpen();
    if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
      throw new RangeError("Query batch rows must be a positive whole number");
    }
    if (!streamsThroughCursor(compiledQuery)) {
      const result = await this.executeQuery<R>(compiledQuery, options);
      for (let start = 0; start < result.rows.length; start += chunkSize) {
        yield { rows: result.rows.slice(start, start + chunkSize) };
      }
      return;
    }
    for await (const frame of this.#executor.cursor(
      compiledQuery.sql,
      kyselyQueryValues(compiledQuery.parameters),
      {
        frameRows: chunkSize,
        ...(options?.signal === undefined ? {} : { signal: options.signal }),
      },
    )) {
      yield { rows: decodeResultRows<R>(frame, this.#resultDecoding) };
    }
  }

  /** A transaction was begun here and has not been ended (it may still be starting). */
  get inTransaction(): boolean {
    return this.#transaction !== null;
  }

  async begin(settings: TransactionSettings): Promise<void> {
    this.#checkOpen();
    // A second BEGIN would orphan the first transaction, whose end nobody could then resolve.
    if (this.#transaction !== null || this.#settling !== null) {
      throw new TypeError("Connection already has an active transaction");
    }
    const levels = new Set([
      "read uncommitted",
      "read committed",
      "repeatable read",
      "serializable",
    ]);
    if (settings.isolationLevel !== undefined && !levels.has(settings.isolationLevel)) {
      throw new TypeError("Unsupported isolation level");
    }
    if (!new Set<unknown>([undefined, "read only", "read write"]).has(settings.accessMode)) {
      throw new TypeError("Unsupported access mode");
    }
    const ready = deferred<undefined>();
    const end = deferred<"commit" | "rollback">();
    const transaction: ActiveTransaction = { end, settled: Promise.resolve(), ended: false };
    const task = this.#driver.transaction(
      async (tx) => {
        if (settings.isolationLevel !== undefined) {
          await tx.execute(`SET TRANSACTION ISOLATION LEVEL ${settings.isolationLevel}`);
        }
        // Released or finished while BEGIN ran: roll back without ever becoming the executor.
        if (transaction.ended) throw rollbackSentinel;
        this.#executor = tx;
        ready.resolve(undefined);
        if ((await end.promise) === "rollback") throw rollbackSentinel;
      },
      { readOnly: settings.accessMode === "read only" },
    );
    const settled = task.then(
      () => undefined,
      (error: unknown) => {
        if (error !== rollbackSentinel) throw error;
      },
    );
    void settled.catch(() => undefined);
    transaction.settled = settled;
    this.#transaction = transaction;
    try {
      await Promise.race([
        ready.promise,
        settled.then(() => {
          throw new TypeError("Transaction ended before BEGIN");
        }),
      ]);
      // Ready, but ended before this BEGIN could report it: it is not a transaction to use.
      if (transaction.ended) throw new TypeError("Transaction ended before BEGIN");
    } catch (error) {
      if (this.#transaction === transaction) {
        this.#transaction = null;
        this.#executor = this.#driver;
      }
      throw error;
    }
  }

  async finish(action: "commit" | "rollback"): Promise<void> {
    const tx = this.#transaction;
    if (tx === null) {
      if (this.#settling !== null) await this.#settling;
      return;
    }
    this.#transaction = null;
    tx.ended = true;
    tx.end.resolve(action);
    const settling = (async () => {
      try {
        await tx.settled;
      } finally {
        this.#executor = this.#driver;
      }
    })();
    void settling.catch(() => undefined);
    this.#settling = settling;
    try {
      await settling;
    } finally {
      if (this.#settling === settling) this.#settling = null;
    }
  }

  async release(): Promise<void> {
    const release = this.#release;
    this.#release = undefined;
    try {
      if (this.#transaction !== null) {
        await this.finish("rollback");
      } else if (this.#settling !== null) {
        await this.#settling.catch(() => undefined);
      }
    } finally {
      release?.();
    }
  }
}

/** `SAVEPOINT name`, `ROLLBACK TO name`, or `RELEASE name` with the name sanitized by Kysely. */
function savepointCommand(command: string, savepointName: string): RawNode {
  return RawNode.createWithChildren([
    RawNode.createWithSql(`${command} `),
    IdentifierNode.create(savepointName),
  ]);
}

/**
 * Kysely's single logical connection over a Minnow 1.0 SQL driver.
 */
export class MinnowKyselyDriver implements Driver {
  readonly #driver: MinnowSqlDriver;
  readonly #resultDecoding: MinnowResultDecoding;
  #queueTail: Promise<void> = Promise.resolve();

  constructor(driver: MinnowSqlDriver, resultDecoding: MinnowResultDecoding = {}) {
    this.#driver = driver;
    this.#resultDecoding = resultDecoding;
  }

  init(): Promise<void> {
    return Promise.resolve();
  }

  async acquireConnection(): Promise<DatabaseConnection> {
    const previous = this.#queueTail;
    let release!: () => void;
    this.#queueTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    return new MinnowAcquiredConnection(this.#driver, this.#resultDecoding, release);
  }

  async beginTransaction(
    connection: DatabaseConnection,
    settings: TransactionSettings,
  ): Promise<void> {
    if (!(connection instanceof MinnowAcquiredConnection)) {
      throw new TypeError("Foreign Minnow Kysely connection");
    }
    // Refused without releasing: the open transaction (and the connection) is still its owner's.
    if (connection.inTransaction) {
      throw new TypeError("Connection already has an active transaction");
    }
    try {
      await connection.begin(settings);
    } catch (error) {
      await connection.release();
      throw error;
    }
  }

  async commitTransaction(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof MinnowAcquiredConnection) {
      await connection.finish("commit");
    }
  }

  async rollbackTransaction(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof MinnowAcquiredConnection) {
      await connection.finish("rollback");
    }
  }

  async savepoint(
    connection: DatabaseConnection,
    savepointName: string,
    compileQuery: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(
      compileQuery(savepointCommand("savepoint", savepointName), createQueryId()),
    );
  }

  async rollbackToSavepoint(
    connection: DatabaseConnection,
    savepointName: string,
    compileQuery: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(
      compileQuery(savepointCommand("rollback to", savepointName), createQueryId()),
    );
  }

  async releaseSavepoint(
    connection: DatabaseConnection,
    savepointName: string,
    compileQuery: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(
      compileQuery(savepointCommand("release", savepointName), createQueryId()),
    );
  }

  async releaseConnection(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof MinnowAcquiredConnection) {
      await connection.release();
    }
  }

  /**
   * Drains in-flight connections and transactions before resolving, without closing the
   * caller-owned Minnow database. Because it awaits active connections (like `pg-pool`),
   * calling `destroy()` from inside a held transaction callback will wait on that transaction.
   */
  async destroy(): Promise<void> {
    let tail: Promise<void>;
    do {
      // A turn's promise only ever resolves (`acquireConnection`).
      tail = this.#queueTail;
      await tail;
    } while (this.#queueTail !== tail);
  }
}
