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
  const names = result.columns.map((column) => column.name);
  return result.tuples().map((tuple) => {
    const row: Record<string, unknown> = {};
    names.forEach((name, index) => {
      const value = tuple[index] ?? null;
      const decode = decoders[index];
      setField(row, name, decode === undefined ? value : decode(value));
    });
    return row as R;
  });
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

/** Ends a transaction that rolls back. A class, not a shared instance: an error made while an app's
 * bundle loads makes V8 parse the whole bundle again (about 50 ms for 4 MB). */
class RollbackSignal extends Error {}

class MinnowAcquiredConnection implements DatabaseConnection {
  readonly #driver: MinnowSqlDriver;
  readonly #resultDecoding: MinnowResultDecoding;
  #executor: MinnowSqlDriver | SqlExecutor;
  #transaction: { end: Deferred<"commit" | "rollback">; settled: Promise<void> } | null = null;
  #release: (() => void) | undefined;

  constructor(driver: MinnowSqlDriver, resultDecoding: MinnowResultDecoding, release: () => void) {
    this.#driver = driver;
    this.#resultDecoding = resultDecoding;
    this.#executor = driver;
    this.#release = release;
  }

  async executeQuery<R>(
    compiledQuery: CompiledQuery,
    options?: AbortableOperationOptions,
  ): Promise<QueryResult<R>> {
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
    if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0) {
      throw new RangeError("Query batch rows must be a positive whole number");
    }
    if (!SelectQueryNode.is(compiledQuery.query)) {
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

  async begin(settings: TransactionSettings): Promise<void> {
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
    const task = this.#driver.transaction(
      async (tx) => {
        if (settings.isolationLevel !== undefined) {
          await tx.execute(`SET TRANSACTION ISOLATION LEVEL ${settings.isolationLevel}`);
        }
        this.#executor = tx;
        ready.resolve(undefined);
        if ((await end.promise) === "rollback") throw new RollbackSignal("minnow kysely rollback");
      },
      { readOnly: settings.accessMode === "read only" },
    );
    const settled = task.then(
      () => undefined,
      (error: unknown) => {
        if (!(error instanceof RollbackSignal)) throw error;
      },
    );
    void settled.catch(() => undefined);
    this.#transaction = { end, settled };
    try {
      await Promise.race([
        ready.promise,
        settled.then(() => {
          throw new TypeError("Transaction ended before BEGIN");
        }),
      ]);
    } catch (error) {
      this.#transaction = null;
      this.#executor = this.#driver;
      throw error;
    }
  }

  async finish(action: "commit" | "rollback"): Promise<void> {
    const tx = this.#transaction;
    if (tx === null) return;
    this.#transaction = null;
    tx.end.resolve(action);
    try {
      await tx.settled;
    } finally {
      this.#executor = this.#driver;
    }
  }

  async release(): Promise<void> {
    const release = this.#release;
    this.#release = undefined;
    try {
      await this.finish("rollback");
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
      tail = this.#queueTail;
      await tail.catch(() => undefined);
    } while (this.#queueTail !== tail);
  }
}
