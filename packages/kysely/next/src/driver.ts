/** Internal 1.0 binding. The published dialect and export map remain unchanged. */
import type { Param, Result, SqlExecutor, Value } from "../../../core/dist/next/owner/api.js";
import { parseJson } from "@minnowdb/core/json";
import {
  IdentifierNode,
  RawNode,
  createQueryId,
  type AbortableOperationOptions,
  type CompiledQuery,
  type DatabaseConnection,
  type Driver,
  type QueryCompiler,
  type QueryResult,
  type TransactionSettings,
} from "kysely";
import { streamsThroughCursor } from "../../dist/driver.js";

export type { MinnowSqlDriver as NativeSqlDriver } from "../../../core/dist/next/owner/sql-driver.js";
import type { MinnowSqlDriver as NativeSqlDriver } from "../../../core/dist/next/owner/sql-driver.js";
export interface NativeResultDecoding {
  readonly numeric?: "number";
  readonly json?: "parse";
}
function parameter(value: unknown, active: Set<unknown>): Param {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "string" ||
    typeof value === "bigint" ||
    value instanceof Uint8Array ||
    value instanceof Date
  )
    return value;
  if (!Array.isArray(value)) throw new TypeError("Unsupported native Kysely parameter");
  if (active.has(value)) throw new TypeError("Cyclic native Kysely parameter");
  active.add(value);
  try {
    return (value as unknown[]).map((item) => parameter(item, active));
  } finally {
    active.delete(value);
  }
}
function parameters(values: readonly unknown[]): Param[] {
  return values.map((value) => parameter(value, new Set()));
}
function rows<R>(result: Result<R>, options: NativeResultDecoding): R[] {
  if (options.numeric === undefined && options.json === undefined) return result.rows();
  let decoding = false;
  for (const column of result.columns)
    if (
      (column.type.kind === "decimal" && options.numeric === "number") ||
      (column.type.kind === "json" && options.json === "parse")
    ) {
      decoding = true;
      break;
    }
  // No column needs decoding: the client's own rows, without rebuilding each one.
  if (!decoding) return result.rows();
  const decoders = result.columns.map((column) => {
    if (column.type.kind === "decimal" && options.numeric === "number")
      return (value: Value): unknown => {
        if (value === null) return value;
        const n = Number(value);
        if (!Number.isFinite(n))
          throw new RangeError(
            `NUMERIC result cannot be represented as a finite number: ${String(value)}`,
          );
        return n;
      };
    if (column.type.kind === "json" && options.json === "parse")
      return (value: Value): unknown => (value === null ? null : parseJson(String(value)));
    return undefined;
  });
  const names = result.columns.map((column) => column.name);
  // Checked once per result, not per cell: only a `__proto__` column needs a defined property
  // (assignment would set the prototype instead).
  const plainNames = !names.includes("__proto__");
  const tuples = result.tuples();
  const out = new Array<R>(tuples.length);
  for (let r = 0; r < tuples.length; r++) {
    const tuple = tuples[r] as ReadonlyArray<Value | undefined>;
    const row: Record<string, unknown> = {};
    let i = 0;
    for (const name of names) {
      const value = tuple[i] ?? null,
        decode = decoders[i];
      i++;
      const decoded = decode === undefined ? value : decode(value);
      if (plainNames) row[name] = decoded;
      else
        Object.defineProperty(row, name, {
          value: decoded,
          enumerable: true,
          configurable: true,
          writable: true,
        });
    }
    out[r] = row as R;
  }
  return out;
}
export { parameters as nativeParameters, rows as nativeRows };
interface Deferred<T> {
  promise: Promise<T>;
  resolve(value: T): void;
  reject(error: unknown): void;
}
function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void, reject!: (error: unknown) => void;
  const promise = new Promise<T>((a, b) => {
    resolve = a;
    reject = b;
  });
  return { promise, resolve, reject };
}
const rollback = new Error("native Kysely rollback");
/**
 * A transaction a connection began: `ended` once `finish` (or `release`) ended it, which may be
 * before its BEGIN completed; it is then never handed out.
 */
interface ActiveTransaction {
  readonly end: Deferred<"commit" | "rollback">;
  settled: Promise<void>;
  ended: boolean;
}

class Connection implements DatabaseConnection {
  #executor: NativeSqlDriver | SqlExecutor;
  #transaction: ActiveTransaction | null = null;
  #settling: Promise<void> | null = null;
  #release: (() => void) | null;
  constructor(
    readonly driver: NativeSqlDriver,
    readonly decoding: NativeResultDecoding,
    release: () => void,
  ) {
    this.#executor = driver;
    this.#release = release;
  }
  #checkOpen(): void {
    if (this.#release === null) throw new TypeError("Native Kysely connection already released");
  }
  async executeQuery<R>(
    query: CompiledQuery,
    options?: AbortableOperationOptions,
  ): Promise<QueryResult<R>> {
    this.#checkOpen();
    const result = await this.#executor.execute<R>(
      query.sql,
      parameters(query.parameters),
      options?.signal === undefined ? undefined : { signal: options.signal },
    );
    return {
      rows: rows(result, this.decoding),
      ...(result.affectedRows === null ? {} : { numAffectedRows: BigInt(result.affectedRows) }),
    };
  }
  async *streamQuery<R>(
    query: CompiledQuery,
    chunkSize: number,
    options?: AbortableOperationOptions,
  ): AsyncIterableIterator<QueryResult<R>> {
    this.#checkOpen();
    if (!Number.isSafeInteger(chunkSize) || chunkSize <= 0)
      throw new RangeError("Query batch rows must be a positive whole number");
    if (!streamsThroughCursor(query)) {
      const result = await this.executeQuery<R>(query, options);
      for (let i = 0; i < result.rows.length; i += chunkSize)
        yield { rows: result.rows.slice(i, i + chunkSize) };
      return;
    }
    for await (const batch of this.#executor.cursor<R>(query.sql, parameters(query.parameters), {
      ...(options?.signal === undefined ? {} : { signal: options.signal }),
      frameRows: chunkSize,
    }))
      yield { rows: rows(batch, this.decoding) };
  }
  /** A transaction was begun here and has not been ended (it may still be starting). */
  get inTransaction(): boolean {
    return this.#transaction !== null;
  }
  async begin(settings: TransactionSettings): Promise<void> {
    this.#checkOpen();
    // A second BEGIN would orphan the first transaction, whose end nobody could then resolve.
    if (this.#transaction !== null || this.#settling !== null)
      throw new TypeError("Native Kysely connection already has an active transaction");
    const levels = new Set([
      "read uncommitted",
      "read committed",
      "repeatable read",
      "serializable",
    ]);
    if (settings.isolationLevel !== undefined && !levels.has(settings.isolationLevel))
      throw new TypeError("Unsupported native Kysely isolation level");
    if (!new Set<unknown>([undefined, "read only", "read write"]).has(settings.accessMode))
      throw new TypeError("Unsupported native Kysely access mode");
    const ready = deferred<undefined>(),
      end = deferred<"commit" | "rollback">();
    const transaction: ActiveTransaction = { end, settled: Promise.resolve(), ended: false };
    const task = this.driver.transaction(
      async (tx) => {
        if (settings.isolationLevel !== undefined)
          await tx.execute(`SET TRANSACTION ISOLATION LEVEL ${settings.isolationLevel}`);
        // Released or finished while BEGIN ran: roll back without ever becoming the executor.
        if (transaction.ended) throw rollback;
        this.#executor = tx;
        ready.resolve(undefined);
        if ((await end.promise) === "rollback") throw rollback;
      },
      { readOnly: settings.accessMode === "read only" },
    );
    const settled = task.then(
      () => undefined,
      (error: unknown) => {
        if (error !== rollback) throw error;
      },
    );
    // Observe both paths before awaiting BEGIN. A rejected BEGIN must release the FIFO hold.
    void settled.catch(() => undefined);
    transaction.settled = settled;
    this.#transaction = transaction;
    try {
      await Promise.race([
        ready.promise,
        settled.then(() => {
          throw new TypeError("Native transaction ended before BEGIN");
        }),
      ]);
      // Ready, but ended before this BEGIN could report it: it is not a transaction to use.
      if (transaction.ended) throw new TypeError("Native transaction ended before BEGIN");
    } catch (error) {
      if (this.#transaction === transaction) {
        this.#transaction = null;
        this.#executor = this.driver;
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
        this.#executor = this.driver;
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
    this.#release = null;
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
function command(prefix: string, name: string): RawNode {
  return RawNode.createWithChildren([
    RawNode.createWithSql(`${prefix} `),
    IdentifierNode.create(name),
  ]);
}
export class NativeKyselyDriver implements Driver {
  #tail: Promise<void> = Promise.resolve();
  constructor(
    readonly driver: NativeSqlDriver,
    readonly decoding: NativeResultDecoding = {},
  ) {}
  init(): Promise<void> {
    return Promise.resolve();
  }
  async acquireConnection(): Promise<DatabaseConnection> {
    const previous = this.#tail,
      gate = deferred<undefined>();
    this.#tail = gate.promise;
    await previous;
    return new Connection(this.driver, this.decoding, () => gate.resolve(undefined));
  }
  async beginTransaction(
    connection: DatabaseConnection,
    settings: TransactionSettings,
  ): Promise<void> {
    if (!(connection instanceof Connection))
      throw new TypeError("Foreign native Kysely connection");
    // Refused without releasing: the open transaction (and the connection) is still its owner's.
    if (connection.inTransaction)
      throw new TypeError("Native Kysely connection already has an active transaction");
    try {
      await connection.begin(settings);
    } catch (error) {
      await connection.release();
      throw error;
    }
  }
  async commitTransaction(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof Connection) await connection.finish("commit");
  }
  async rollbackTransaction(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof Connection) await connection.finish("rollback");
  }
  async releaseConnection(connection: DatabaseConnection): Promise<void> {
    if (connection instanceof Connection) await connection.release();
  }
  async savepoint(
    connection: DatabaseConnection,
    name: string,
    compile: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(compile(command("savepoint", name), createQueryId()));
  }
  async rollbackToSavepoint(
    connection: DatabaseConnection,
    name: string,
    compile: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(compile(command("rollback to", name), createQueryId()));
  }
  async releaseSavepoint(
    connection: DatabaseConnection,
    name: string,
    compile: QueryCompiler["compileQuery"],
  ): Promise<void> {
    await connection.executeQuery(compile(command("release", name), createQueryId()));
  }
  async destroy(): Promise<void> {
    let tail: Promise<void>;
    do {
      tail = this.#tail;
      await tail.catch(() => undefined);
    } while (this.#tail !== tail);
  }
}
