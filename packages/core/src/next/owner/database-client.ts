import { linkSignals, ownedController, sharedSignal, sharedSignalCache } from "../signals.js";
import type {
  CheckIntegrityOptions,
  CompactOptions,
  CompactReport,
  CorruptIndexReport,
  IntegrityReport,
  InvalidIndexReport,
  ReindexReport,
} from "../access/write-path.js";
import type { AnyTable, AnyView, SchemaDefinition } from "../../engine/schema.js";
import type { WireMigrationStep } from "../../engine/schema-wire.js";
import type { MigrationOptions } from "./catalog-migration.js";
import type { MemoryStats, WireMigrationPlan } from "./compose.js";
import type { CatalogDescription, ExplainDescription } from "./inspection.js";
import type {
  SnapshotApi,
  SnapshotExportOptions,
  SnapshotImportOptions,
  SnapshotSummary,
} from "./snapshot-api.js";
export type {
  CheckIntegrityOptions,
  CompactOptions,
  CompactReport,
  CorruptIndexReport,
  IntegrityReport,
  InvalidIndexReport,
  MemoryStats,
  MigrationOptions,
  ReindexReport,
  SnapshotApi,
  SnapshotExportOptions,
  SnapshotImportOptions,
  SnapshotSummary,
  WireMigrationPlan,
  WireMigrationStep,
};
/** The client facade. ProtocolClient remains the sole sequence/retry/outcome dispatcher. */
import type {
  CallOptions,
  Cursor,
  CursorOptions,
  InsertOptions,
  KeyChange,
  KeyChangeOptions,
  KeyInput,
  KeyValue,
  Value,
  KeyedChanges,
  Param,
  PreparedStatement,
  Result,
  Row,
  TransactionOptions,
  UpsertConflictOperator,
  UpsertConflictWhere,
  UpsertOptions,
  WriteInput,
  WriteOptions,
  ClientStatus,
  MinnowClient,
  SchemaCatalog,
  SqlExecutor,
  StorageStats,
} from "./api.js";
export type { StorageStats, UpsertConflictOperator, UpsertConflictWhere, UpsertOptions };
import { resultColumn } from "./api.js";
import { assertSqlArgs, ProtocolClient, type ProtocolTask } from "./client.js";
import { callResult, callTask, cancelledReason, type RequestBody } from "./client-call.js";
import { clientCursor } from "./client-cursor.js";
import { writeColumns, type PreparedWriteColumns } from "./client-input.js";
import { ClientClosedError } from "./errors.js";
import { SessionLostError } from "../errors.js";
import { storageUnresponsive } from "../storage-errors.js";
import type { WireInputColumn } from "./frame.js";
import { localClone, sharedMemoryRefusal } from "./local-clone.js";
import { copyUint8Array, isSharedMemory, isUint8ArrayBrand } from "../buffer-brand.js";
import {
  DEFAULT_RESULT_WINDOW_BYTES,
  type BatchWrite,
  type WireUpsertConflictWhere,
  type WireValue,
  type ResolvedKeys,
} from "./protocol.js";
import { decodeResult } from "./result.js";
import { decodeFlat, required } from "./result-values.js";
import { LiveStore, type LiveStoreOptions } from "./live-store.js";

const MIGRATE_LITERAL_REF_KEY = "$minnowLiteralRef";

function encodeMigrateLiteral(
  value: boolean | number | bigint | string | Date | Uint8Array,
  literals: WireValue[],
): boolean | number | string | { readonly [MIGRATE_LITERAL_REF_KEY]: number } {
  if (
    value instanceof Date ||
    typeof value === "bigint" ||
    value instanceof Uint8Array ||
    (typeof value === "number" && (!Number.isFinite(value) || Object.is(value, -0)))
  ) {
    const index = literals.length;
    literals.push(value instanceof Uint8Array ? new Uint8Array(value) : value);
    return { [MIGRATE_LITERAL_REF_KEY]: index };
  }
  return value;
}

function encodeColumnForWire(
  definition: AnyTable["columns"][string],
  literals: WireValue[],
): Record<string, unknown> {
  const rawBackfill =
    typeof definition.backfillValue === "function"
      ? definition.backfillValue()
      : definition.backfillValue;
  const rawNativeBackfill =
    typeof definition.nativeBackfillValue === "function"
      ? definition.nativeBackfillValue()
      : definition.nativeBackfillValue;
  const defaultSpec =
    definition.defaultSpec === undefined
      ? undefined
      : definition.defaultSpec.kind === "literal"
        ? {
            kind: "literal" as const,
            value: encodeMigrateLiteral(definition.defaultSpec.value, literals),
          }
        : { ...definition.defaultSpec };
  return {
    type: definition.type,
    isNullable: definition.isNullable,
    isUnique: definition.isUnique,
    ...(definition.integer ? { integer: true } : {}),
    ...(definition.declaredTypeName === undefined
      ? {}
      : { declaredTypeName: definition.declaredTypeName }),
    ...(definition.sqlDomain === undefined
      ? {}
      : { sqlDomain: structuredClone(definition.sqlDomain) }),
    ...(definition.withoutTimeZone === true ? { withoutTimeZone: true } : {}),
    ...(defaultSpec === undefined ? {} : { defaultSpec }),
    ...(definition.nativeDefaultValue === undefined
      ? {}
      : { nativeDefaultValue: encodeMigrateLiteral(definition.nativeDefaultValue, literals) }),
    ...(definition.generatedSpec === undefined
      ? {}
      : { generatedSpec: { ...definition.generatedSpec } }),
    ...(definition.renamedFromName === undefined
      ? {}
      : { renamedFromName: definition.renamedFromName }),
    ...(definition.reference === undefined ? {} : { reference: { ...definition.reference } }),
    ...(definition.enumValues === undefined ? {} : { enumValues: [...definition.enumValues] }),
    ...(rawBackfill === undefined
      ? {}
      : { backfillValue: encodeMigrateLiteral(rawBackfill, literals) }),
    ...(rawNativeBackfill === undefined
      ? {}
      : { nativeBackfillValue: encodeMigrateLiteral(rawNativeBackfill, literals) }),
  };
}

function encodeTableForWire(definition: AnyTable, literals: WireValue[]): Record<string, unknown> {
  const indexes = definition.indexes ?? [];
  return {
    name: definition.name,
    columns: Object.fromEntries(
      Object.entries(definition.columns).map(([name, columnDefinition]) => [
        name,
        encodeColumnForWire(columnDefinition, literals),
      ]),
    ),
    ...(definition.primaryKey.length === 0 ? {} : { primaryKey: [...definition.primaryKey] }),
    ...(definition.foreignKeys.length === 0
      ? {}
      : { foreignKeys: structuredClone(definition.foreignKeys) }),
    ...(definition.checks.length === 0
      ? {}
      : { checks: definition.checks.map((check) => ({ ...check })) }),
    ...(indexes.length === 0
      ? {}
      : {
          indexes: indexes.map((index) => ({
            name: index.name,
            columns: index.columns.map((entry) =>
              typeof entry === "string" ? entry : { ...entry },
            ),
            ...(index.unique === undefined ? {} : { unique: index.unique }),
          })),
        }),
  };
}

function encodeViewForWire(definition: AnyView, literals: WireValue[]): Record<string, unknown> {
  return {
    name: definition.name,
    sql: definition.sql,
    columns: Object.fromEntries(
      Object.entries(definition.columns).map(([name, columnDefinition]) => [
        name,
        encodeColumnForWire(columnDefinition, literals),
      ]),
    ),
  };
}

function encodeSchemaForWire(
  definition: SchemaDefinition<readonly AnyTable[]>,
): readonly [string, readonly WireValue[]] {
  const literals: WireValue[] = [];
  const wire = {
    tables: definition.tables.map((t) => encodeTableForWire(t, literals)),
    ...(definition.views.length === 0
      ? {}
      : { views: definition.views.map((v) => encodeViewForWire(v, literals)) }),
  };
  return [JSON.stringify(wire), literals];
}
export interface ClientLifecycle {
  readonly ready: Promise<void>;
  status?(): ClientStatus;
  subscribeStatus?(listener: (status: ClientStatus) => void): () => void;
  /** `close()` began: it waits for requests under way, so what they wait for must not take long. */
  closing?(): void;
  close?(): Promise<void>;
}
interface Shared {
  readonly protocol: ProtocolClient;
  readonly calls: Set<Promise<unknown>>;
  readonly cursors: Set<WeakRef<Cursor<unknown>>>;
  closing: boolean;
  nextSession: number;
}
interface WeakSetPrunerEntry {
  readonly set: { delete(value: never): boolean };
  readonly ref: WeakRef<object>;
}
// Use a plain data token (never a closure created alongside `store` or `cursor`), because JS
// engines share one lexical context across sibling closures in the same function scope and would
// keep the weakly tracked object strongly reachable through the FinalizationRegistry held value.
const weakSetPruner =
  typeof FinalizationRegistry === "function"
    ? new FinalizationRegistry<WeakSetPrunerEntry>(({ set, ref }) => {
        set.delete(ref as never);
      })
    : null;

function registerWeakSetCleanup<T extends object>(
  set: Set<WeakRef<T>>,
  ref: WeakRef<T>,
  target: T,
): void {
  weakSetPruner?.register(target, { set, ref }, ref);
}
interface Scope {
  active: boolean;
  readonly session: number;
  /** Its BEGIN, until the owner answers it. */
  opening: ProtocolTask | null;
  rolledBack: boolean;
  readonly preparations: Set<PreparedStatement>;
  readonly calls: Set<Promise<unknown>>;
  readonly cursors: Set<Cursor<unknown>>;
  failure: { error: unknown } | null;
}
const UPSERT_CONFLICT_OPERATORS = new Set<string>([
  "=",
  "<>",
  "<",
  "<=",
  ">",
  ">=",
  "is",
  "is not",
]);

/** Nesting past this is refused: no SQL array has that many dimensions, and a recursive copy
 * of a deeper caller value could overflow the stack. */
const MAX_CONFLICT_VALUE_DEPTH = 32;

// eslint-disable-next-line @typescript-eslint/unbound-method -- Intrinsic, called with its receiver.
const intrinsicGetTime = Date.prototype.getTime;

function invalidConflictValue(): TypeError {
  return new TypeError("upsert conflictWhere.value must be a valid parameter value");
}

/**
 * Validates and copies a guarded upsert's comparison value in one walk, so what is sent is what
 * was checked and the caller cannot change it afterwards. Bytes and dates are copied through their
 * internal slots (an overridden `getTime`, `buffer` or `length` changes nothing); shared memory is
 * refused like every other protocol input (local-clone.ts); a cyclic or deeper-than-any-SQL-array
 * value is refused with `TypeError` instead of overflowing the stack.
 */
function cloneConflictValue(value: unknown, ancestors: Set<unknown>, depth: number): WireValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string"
  )
    return value;
  if (typeof value !== "object") throw invalidConflictValue();
  if (isSharedMemory(value)) throw sharedMemoryRefusal();
  if (isUint8ArrayBrand(value)) return copyUint8Array(value);
  if (Array.isArray(value)) {
    if (depth >= MAX_CONFLICT_VALUE_DEPTH)
      throw new TypeError(
        `upsert conflictWhere.value nests deeper than ${String(MAX_CONFLICT_VALUE_DEPTH)} arrays`,
      );
    if (ancestors.has(value)) throw new TypeError("upsert conflictWhere.value contains a cycle");
    ancestors.add(value);
    const source = value as readonly unknown[];
    const length = source.length;
    const copy = new Array<WireValue>(length);
    for (let i = 0; i < length; i++) copy[i] = cloneConflictValue(source[i], ancestors, depth + 1);
    ancestors.delete(value);
    return copy;
  }
  // Brand-check [[DateValue]] directly so cross-realm Date instances are copied cleanly without
  // relying on same-realm `instanceof Date`.
  let time: number;
  try {
    time = intrinsicGetTime.call(value);
  } catch {
    throw invalidConflictValue();
  }
  return new Date(time);
}

function normalizeConflictWhere(raw: unknown): WireUpsertConflictWhere {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw))
    throw new TypeError("upsert conflictWhere must be an object");
  const candidate = raw as { column?: unknown; operator?: unknown; value?: unknown };
  if (typeof candidate.column !== "string" || candidate.column.length === 0)
    throw new TypeError("upsert conflictWhere.column must be a non-empty string");
  if (typeof candidate.operator !== "string" || !UPSERT_CONFLICT_OPERATORS.has(candidate.operator))
    throw new TypeError(`Invalid upsert conflictWhere operator: ${String(candidate.operator)}`);
  const value = cloneConflictValue(candidate.value, new Set(), 0);
  if (
    (candidate.operator === "is" || candidate.operator === "is not") &&
    value !== null &&
    typeof value !== "boolean"
  )
    throw new TypeError(
      `upsert conflictWhere operator "${candidate.operator}" requires null or a boolean value`,
    );
  return {
    column: candidate.column,
    operator: candidate.operator as UpsertConflictOperator,
    value,
  };
}

function collectColumnTransfer(columns: readonly WireInputColumn[]): ArrayBuffer[] {
  const buffers = new Set<ArrayBuffer>();
  for (const col of columns) {
    if (col.kind === "values") continue;
    if (col.kind === "utf8") {
      if (col.bytes.buffer instanceof ArrayBuffer) buffers.add(col.bytes.buffer);
      if (col.offsets.buffer instanceof ArrayBuffer) buffers.add(col.offsets.buffer);
    } else if (col.values.buffer instanceof ArrayBuffer) {
      buffers.add(col.values.buffer);
    }
    if (col.validity !== null && col.validity.buffer instanceof ArrayBuffer) {
      buffers.add(col.validity.buffer);
    }
  }
  return [...buffers];
}

/** A write's rows as columns; `KeyedChanges` have the keys apart from the new values. */
function preparedWrite(
  op: BatchWrite["op"],
  rows: WriteInput | KeyedChanges,
): PreparedWriteColumns & { readonly keys?: readonly WireInputColumn[] } {
  if (Array.isArray(rows) || !("keys" in rows)) return writeColumns(rows as WriteInput);
  const { keys, changes } = rows as KeyedChanges;
  const [first] = keys;
  const width = Array.isArray(first) ? first.length : 1;
  const columns: Record<string, Param[]> = {};
  for (let c = 0; c < width; c++) columns[c] = [];
  for (const key of keys) {
    const values = (Array.isArray(key) ? key : [key]) as readonly KeyValue[];
    if (values.length !== width) throw new TypeError("The keys have different numbers of values");
    for (const [c, value] of values.entries()) required(columns[c]).push(value);
  }
  const named = writeColumns({ columns });
  if (op === "merge" || keys.length === 0)
    return {
      names: [],
      columns: [],
      rowCount: keys.length,
      transfer: named.transfer,
      keys: named.columns,
    };
  const values = writeColumns({ columns: changes });
  if (values.names.length === 0) throw new TypeError("changes names no column");
  if (values.rowCount !== keys.length)
    throw new TypeError(
      `${String(keys.length)} keys have ${String(values.rowCount)} rows of changes`,
    );
  return { ...values, transfer: [...values.transfer, ...named.transfer], keys: named.columns };
}

/** `keys` with those the owner resolved in the form that a query returns. */
function resolvedKeys(keys: readonly KeyInput[], { columns, parts }: ResolvedKeys): KeyInput[] {
  const current = [...keys];
  for (const { rows, columns: vectors } of parts) {
    const values = vectors.map(({ data, validity, length }, c) => {
      const out: Value[] = [];
      decodeFlat(required(columns[c]), data, validity, length, out, 0);
      return out as KeyValue[];
    });
    const [only] = values;
    for (const [k, row] of rows.entries())
      current[row] =
        values.length === 1 && only !== undefined
          ? required(only[k])
          : values.map((column) => required(column[k]));
  }
  return current;
}

/** A public method whose body is still to come. */
const notImplemented = (method: string, ...args: readonly unknown[]): Promise<never> =>
  Promise.reject(new Error(`${method} is not implemented yet (${String(args.length)} arguments)`));

class ClientSql implements SqlExecutor {
  constructor(
    protected readonly shared: Shared,
    protected readonly session = 0,
    private readonly scope: Scope | null = null,
    private readonly scopeSignal?: AbortSignal,
  ) {}
  /** Per-transaction composite cache so entries are reclaimed when the transaction ends. */
  readonly #pairs = sharedSignalCache();
  private signal(signal?: AbortSignal): AbortSignal | undefined {
    if (this.scopeSignal === undefined) return signal;
    if (signal === undefined || signal === this.scopeSignal) return this.scopeSignal;
    // Reuse one composite per distinct signal pair while both live (next/signals.ts), rather than
    // allocating a new composite per statement.
    return sharedSignal([this.scopeSignal, signal], this.#pairs);
  }
  protected check(): void {
    if (this.shared.closing) throw new ClientClosedError();
    if (this.scope !== null) {
      if (!this.scope.active) throw new TypeError("Transaction is closed");
    }
  }
  protected track<T>(promise: Promise<T>): Promise<T> {
    this.shared.calls.add(promise);
    this.scope?.calls.add(promise);
    const finish = () => {
      this.shared.calls.delete(promise);
      this.scope?.calls.delete(promise);
    };
    promise.then(finish, (error: unknown) => {
      if (this.scope !== null) this.scope.failure ??= { error };
      finish();
    });
    return promise;
  }
  protected async request<TRow = Row>(
    body: RequestBody,
    options: CallOptions = {},
  ): Promise<Result<TRow>> {
    this.check();
    return this.track(callResult<TRow>(this.shared.protocol, body, this.signal(options.signal)));
  }
  async query<TRow = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: CallOptions = {},
  ): Promise<Result<TRow>> {
    return this.statement(sql, params, options, true);
  }
  async execute<TRow = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: CallOptions = {},
  ): Promise<Result<TRow>> {
    return this.statement(sql, params, options, false);
  }
  private statement<TRow>(
    sql: string,
    params: readonly Param[],
    options: CallOptions,
    queryOnly: boolean,
    prepared: number | null = null,
  ): Promise<Result<TRow>> {
    try {
      assertSqlArgs(sql, params);
    } catch (error) {
      return Promise.reject(error instanceof Error ? error : new TypeError(String(error)));
    }
    return this.request(
      {
        t: "statement",
        session: this.session,
        text: sql,
        prepared,
        knownColumnsVersion: -1,
        params,
        queryOnly,
        ...(this.session === 0 ? {} : { scopedTransaction: true }),
        result: {
          windowBytes: DEFAULT_RESULT_WINDOW_BYTES,
          frameRows: null,
          wantRows: true,
          buffered: true,
        },
      },
      options,
    );
  }
  cursor<TRow = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: CursorOptions = {},
  ): Cursor<TRow> {
    return this.openCursor(sql, params, options);
  }
  queryCursor<TRow = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: CursorOptions = {},
  ): Cursor<TRow> {
    return this.cursor(sql, params, options);
  }
  private openCursor<TRow>(
    sql: string,
    params: readonly Param[],
    options: CursorOptions,
    prepared: number | null = null,
  ): Cursor<TRow> {
    this.check();
    const signal = this.signal(options.signal);
    const sharedCursors = this.shared.cursors;
    const scope = this.scope;
    let sharedRef: WeakRef<Cursor<unknown>> | null = null;
    let scopeCursor: Cursor<unknown> | null = null;
    const cursor = clientCursor<TRow>(
      this.shared.protocol,
      sql,
      params,
      this.session,
      { ...options, ...(signal === undefined ? {} : { signal }) },
      () => {
        if (sharedRef !== null) {
          sharedCursors.delete(sharedRef);
          weakSetPruner?.unregister(sharedRef);
        }
        if (scope !== null && scopeCursor !== null) scope.cursors.delete(scopeCursor);
      },
      prepared,
      () => this.check(),
    );
    sharedRef = new WeakRef(cursor);
    sharedCursors.add(sharedRef);
    registerWeakSetCleanup(sharedCursors, sharedRef, cursor);
    if (scope !== null) {
      scopeCursor = cursor;
      scope.cursors.add(scopeCursor);
    }
    return cursor;
  }
  async prepare(sql: string, options: CallOptions = {}): Promise<PreparedStatement> {
    this.check();
    assertSqlArgs(sql);
    const signal = this.signal(options.signal);
    signal?.throwIfAborted();
    const task = this.shared.protocol.prepareTask(sql, this.session);
    const info = await this.track(callTask(this.shared.protocol, task, signal));
    try {
      this.check();
    } catch (error) {
      this.shared.protocol.unprepare(info.id);
      throw error;
    }
    let closed = false;
    const check = () => {
      this.check();
      if (closed) throw new TypeError("Prepared statement is closed");
    };
    const prepared: PreparedStatement = {
      sql,
      columns: info.columns.map(resultColumn),
      parameters: info.parameters,
      query: async <TRow = Row>(params: readonly Param[] = [], call: CallOptions = {}) => {
        check();
        return this.statement<TRow>(sql, params, call, true, info.id);
      },
      execute: async <TRow = Row>(params: readonly Param[] = [], call: CallOptions = {}) => {
        check();
        return this.statement<TRow>(sql, params, call, false, info.id);
      },
      cursor: <TRow = Row>(params: readonly Param[] = [], call: CursorOptions = {}) => {
        check();
        return this.openCursor<TRow>(sql, params, call, info.id);
      },
      close: () => {
        if (closed) return;
        closed = true;
        this.scope?.preparations.delete(prepared);
        this.shared.protocol.unprepare(info.id);
      },
    };
    this.scope?.preparations.add(prepared);
    return prepared;
  }
  private async write(
    op: BatchWrite["op"],
    table: string,
    rows: WriteInput | KeyedChanges,
    options: InsertOptions & UpsertOptions,
  ): Promise<Result> {
    this.check();
    options.signal?.throwIfAborted();
    if (op !== "upsert" && options.conflictWhere !== undefined) {
      throw new TypeError("conflictWhere is only supported on upsert()");
    }
    if (op !== "insert" && options.ignoreConflicts === true) {
      throw new TypeError("ignoreConflicts is only supported on insert()");
    }
    const conflictWhere =
      op === "upsert" && options.conflictWhere !== undefined
        ? normalizeConflictWhere(options.conflictWhere)
        : undefined;
    // Refuses shared memory in what it reads, each property once (client-input.ts).
    const prepared = preparedWrite(op, rows);
    const rawBody = {
      t: "write" as const,
      session: this.session,
      table,
      op,
      names: prepared.names,
      columns: prepared.columns,
      rowCount: prepared.rowCount,
      ...(prepared.keys === undefined ? {} : { keys: prepared.keys }),
      returning: options.returning ?? null,
      ignoreConflicts: options.ignoreConflicts ?? false,
      ...(conflictWhere === undefined ? {} : { conflictWhere }),
      result: {
        windowBytes: DEFAULT_RESULT_WINDOW_BYTES,
        frameRows: null,
        wantRows: true,
        buffered: true,
      },
    };
    this.check();
    const signal = this.signal(options.signal);
    signal?.throwIfAborted();
    // The one copy of the caller's input: the request owns it (`owned`), so an in-process port
    // delivers it without a second copy, and a caller that changes its rows or typed arrays after
    // this call cannot change what is written.
    const input =
      prepared.transfer.length > 0 ? localClone(rawBody, prepared.transfer) : localClone(rawBody);
    const wireTransfer = collectColumnTransfer([...input.columns, ...(input.keys ?? [])]);
    const task = this.shared.protocol.send(
      input,
      signal === undefined
        ? wireTransfer.length > 0
          ? { transfer: wireTransfer, owned: true }
          : { owned: true }
        : wireTransfer.length > 0
          ? { signal, transfer: wireTransfer, owned: true }
          : { signal, owned: true },
    );
    return this.track(
      task.promise.then(decodeResult<Row>, (error: unknown) => {
        throw cancelledReason(error, signal);
      }),
    );
  }
  insert(table: string, rows: WriteInput, options: InsertOptions = {}): Promise<Result> {
    return this.write("insert", table, rows, options);
  }
  upsert(table: string, rows: WriteInput, options: UpsertOptions = {}): Promise<Result> {
    return this.write("upsert", table, rows, options);
  }
  update(
    table: string,
    rows: WriteInput | KeyedChanges,
    options: WriteOptions = {},
  ): Promise<Result> {
    return this.write("update", table, rows, options);
  }
  delete(table: string, rows: WriteInput, options: WriteOptions = {}): Promise<Result> {
    return this.write("delete", table, rows, options);
  }
  async resolveKey(table: string, key: KeyInput, options: CallOptions = {}): Promise<KeyInput> {
    const [current] = await this.resolveKeys(table, [key], options);
    return current ?? key;
  }
  async resolveKeys(
    table: string,
    keys: readonly KeyInput[],
    options: CallOptions = {},
  ): Promise<KeyInput[]> {
    this.check();
    const signal = this.signal(options.signal);
    signal?.throwIfAborted();
    // The keys as they are now: the caller may change its arrays while the reply is on its way.
    const args = localClone([table, keys]);
    const task = this.shared.protocol.send(
      { t: "admin", session: this.session, op: "resolveKeys", args },
      signal === undefined ? {} : { signal },
    );
    const { value } = await this.track(callTask(this.shared.protocol, task, signal));
    return resolvedKeys(args[1] as readonly KeyInput[], value as ResolvedKeys);
  }
  mergeKey(table: string, from: KeyInput, to: KeyInput, options?: CallOptions): Promise<void> {
    return this.write("merge", table, { keys: [from, to], changes: {} }, options ?? {}).then(
      () => undefined,
    );
  }
}
export class MinnowDatabaseClient extends ClientSql implements MinnowClient {
  readonly #liveStores = new Set<WeakRef<{ close(): Promise<void> }>>();
  readonly #snapshotStreams = new Set<{ close(): Promise<void> }>();
  readonly #activeTransactions = new Set<Scope>();
  /** Ends this client's integrity checks, which may take long: `close()` waits for its calls. */
  readonly #checkAbort = ownedController();
  liveQuery<R extends object = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: LiveStoreOptions<R> = {},
  ): LiveStore<R> {
    this.check();
    assertSqlArgs(sql, params);
    const store = new LiveStore<R>(this.shared.protocol, sql, params, options);
    // A parameter or options getter can close the client while the store captures its source.
    if (this.shared.closing) {
      void this.track(store.close());
      throw new ClientClosedError();
    }
    const stores = this.#liveStores;
    const ref = new WeakRef<{ close(): Promise<void> }>(store);
    const close = store.close.bind(store);
    store.close = async () => {
      try {
        await close();
      } finally {
        stores.delete(ref);
        weakSetPruner?.unregister(ref);
      }
    };
    stores.add(ref);
    registerWeakSetCleanup(stores, ref, store);
    return store;
  }
  readonly #lifecycle: ClientLifecycle;
  #close: Promise<void> | null = null;
  constructor(protocol: ProtocolClient, lifecycle: ClientLifecycle) {
    super({ protocol, calls: new Set(), cursors: new Set(), closing: false, nextSession: 0 });
    this.#lifecycle = lifecycle;
    lifecycle.ready.catch(() => undefined);
  }
  get status(): ClientStatus {
    return this.shared.closing
      ? "closed"
      : (this.#lifecycle.status?.() ?? (this.shared.protocol.connected ? "ready" : "connecting"));
  }
  onStatusChange(listener: (status: ClientStatus) => void): () => void {
    if (this.shared.closing || this.#lifecycle.subscribeStatus === undefined) {
      return () => undefined;
    }
    return this.#lifecycle.subscribeStatus(listener);
  }
  async ready(): Promise<void> {
    this.check();
    await this.#lifecycle.ready;
    this.check();
  }
  async transaction<T>(
    body: (tx: SqlExecutor) => Promise<T>,
    options: TransactionOptions = {},
  ): Promise<T> {
    this.check();
    const signal = options.signal;
    const readOnly = options.readOnly ?? false;
    signal?.throwIfAborted();
    if (this.shared.nextSession === Number.MAX_SAFE_INTEGER)
      return Promise.reject(new RangeError("Transaction session ids are exhausted"));
    const session = ++this.shared.nextSession;
    const scope: Scope = {
      active: true,
      session,
      opening: null,
      rolledBack: false,
      calls: new Set(),
      cursors: new Set(),
      preparations: new Set(),
      failure: null,
    };
    const tx = new ClientSql(this.shared, session, scope, signal);
    this.#activeTransactions.add(scope);
    const run = async () => {
      let begin: ProtocolTask | null = null;
      let failed = false;
      try {
        begin = this.shared.protocol.send(
          { t: "begin", session, readOnly },
          signal === undefined ? {} : { signal },
        );
        scope.opening = begin;
        await this.track(callTask(this.shared.protocol, begin, signal));
        scope.opening = null;
        this.check();
        signal?.throwIfAborted();
        const value = await body(tx);
        await Promise.allSettled([...scope.cursors].map((cursor) => cursor.close()));
        await Promise.allSettled([...scope.calls]);
        scope.active = false;
        this.#activeTransactions.delete(scope);
        signal?.throwIfAborted();
        this.check();
        const committed = await this.track(
          callTask(
            this.shared.protocol,
            this.shared.protocol.send({ t: "commit", session, retire: true }),
            signal,
          ),
        );
        // An ERROR reply does not carry transaction state. The owner's COMMIT reply is the
        // authority: caught errors may have recovered through a savepoint, or left it failed.
        if (committed.summary.command !== "COMMIT") {
          if (scope.failure !== null) throw scope.failure.error;
          throw new TypeError("The transaction rolled back instead of committing");
        }
        return value;
      } catch (error) {
        failed = true;
        scope.active = false;
        this.#activeTransactions.delete(scope);
        await Promise.allSettled([...scope.cursors].map((cursor) => cursor.close()));
        await Promise.allSettled([...scope.calls]);
        // A BEGIN that was never sent opened nothing on the owner, so there is no ROLLBACK to send
        // or reply to wait for.
        if (!scope.rolledBack && (begin === null || begin.sent())) {
          scope.rolledBack = true;
          // Lost with its owner, it is over: only the next owner answers, and there may be none.
          const over =
            storageUnresponsive(error) !== null ||
            (error instanceof SessionLostError && error.lost === "transaction");
          try {
            const { promise } = this.shared.protocol.send({ t: "rollback", session, retire: true });
            if (over) promise.catch(() => undefined);
            else await this.track(promise);
          } catch {
            /* Preserve terminal cause, including unknown effect. */
          }
        }
        // close() took the BEGIN back.
        if (scope.opening !== null && this.shared.closing) throw new ClientClosedError();
        throw error;
      } finally {
        scope.active = false;
        this.#activeTransactions.delete(scope);
        for (const prepared of scope.preparations) {
          if (failed) {
            try {
              prepared.close();
            } catch {
              /* Cleanup must not mask the transaction's terminal failure. */
            }
          } else prepared.close();
        }
        if (failed) {
          this.shared.protocol.retireSession(session, { force: true });
        } else this.shared.protocol.retireSession(session);
      }
    };
    // User callbacks may await close(). Only actual requests/cursors are teardown
    // dependencies: tracking the callback itself would make close wait on itself.
    return run();
  }
  async catalog(options: CallOptions = {}): Promise<SchemaCatalog> {
    this.check();
    options.signal?.throwIfAborted();
    return (
      await this.track(
        callTask(
          this.shared.protocol,
          this.shared.protocol.send({ t: "admin", op: "catalog", args: [] }),
          options.signal,
        ),
      )
    ).value as SchemaCatalog;
  }
  onKeyChanges(
    listener: (changes: readonly KeyChange[]) => void,
    options?: KeyChangeOptions,
  ): Promise<() => Promise<void>> {
    return notImplemented("onKeyChanges", listener, options);
  }
  /** Detached caller-owned metadata, against the default SQL session's catalog. */
  async describeCatalog(options: CallOptions = {}): Promise<CatalogDescription> {
    this.check();
    options.signal?.throwIfAborted();
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", session: 0, op: "describeCatalog", args: [] }),
        options.signal,
      ),
    );
    return task.value as CatalogDescription;
  }
  /** Logical lowered operators; never executes SQL or claims runtime measurements. */
  async explain(sql: string, options: CallOptions = {}): Promise<ExplainDescription> {
    this.check();
    assertSqlArgs(sql);
    options.signal?.throwIfAborted();
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", session: 0, op: "explain", args: [sql] }),
        options.signal,
      ),
    );
    return task.value as ExplainDescription;
  }
  /** Runs physical/extent-space, catalog/index validity, and logical index integrity checks on the owner. */
  async checkIntegrity(options: CheckIntegrityOptions = {}): Promise<IntegrityReport> {
    this.check();
    options.signal?.throwIfAborted();
    const args = options.verifyIndexes === undefined ? [] : [options.verifyIndexes];
    const signal =
      options.signal === undefined
        ? this.#checkAbort.signal
        : sharedSignal([this.#checkAbort.signal, options.signal]);
    // The request takes the signal too: one that waits for its place in the window has no
    // sequence to cancel yet.
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", op: "checkIntegrity", args }, { signal }),
        signal,
      ),
    );
    return task.value as IntegrityReport;
  }
  /**
   * Rebuilds standalone secondary indexes in one atomic DDL write transaction on the owner.
   * Primary-key, unique-constraint, and FK-support indexes are refused with SQLSTATE `2BP01`.
   */
  async reindex(
    tableName?: string,
    indexName?: string,
    options: CallOptions = {},
  ): Promise<ReindexReport> {
    this.check();
    options.signal?.throwIfAborted();
    if (indexName !== undefined && tableName === undefined)
      throw new TypeError("reindex requires tableName when indexName is specified");
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send(
          {
            t: "admin",
            op: "reindex",
            args: [tableName ?? null, indexName ?? null],
          },
          options.signal === undefined
            ? { mutation: true }
            : { signal: options.signal, mutation: true },
        ),
        options.signal,
      ),
    );
    return task.value as ReindexReport;
  }
  /**
   * Compacts dead/sparse row groups, refreshes planning statistics, merges index runs, and
   * relocates tail extents into lower free space so backing files can shrink.
   */
  async compact(options: CompactOptions = {}): Promise<CompactReport> {
    this.check();
    options.signal?.throwIfAborted();
    const args = options.tableName === undefined ? [] : [options.tableName];
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send(
          { t: "admin", op: "compact", args },
          options.signal === undefined
            ? { mutation: true }
            : { signal: options.signal, mutation: true },
        ),
        options.signal,
      ),
    );
    return task.value as CompactReport;
  }
  /** Reports governor and write-path memory accounting snapshot from the owner. */
  async memoryStats(options: CallOptions = {}): Promise<MemoryStats> {
    this.check();
    options.signal?.throwIfAborted();
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", op: "memoryStats", args: [] }),
        options.signal,
      ),
    );
    return task.value as MemoryStats;
  }
  /** Reports write-path and storage accounting statistics from the owner. */
  async storageStats(options: CallOptions = {}): Promise<StorageStats> {
    this.check();
    options.signal?.throwIfAborted();
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", op: "storageStats", args: [] }),
        options.signal,
      ),
    );
    return task.value as StorageStats;
  }
  /**
   * Applies a declarative schema migration atomically on the owner across the wire boundary.
   * Acquires the owner's exclusive DDL writer turn; do not await `migrate()` inside an open
   * transaction callback on the same client, or it will wait for that transaction to finish.
   */
  async migrate(
    definition: SchemaDefinition<readonly AnyTable[]>,
    options: MigrationOptions = {},
  ): Promise<WireMigrationPlan> {
    this.check();
    options.signal?.throwIfAborted();
    const raw: unknown = definition;
    if (
      typeof raw !== "object" ||
      raw === null ||
      !Array.isArray((raw as { tables?: unknown }).tables)
    )
      throw new TypeError("migrate() requires a SchemaDefinition");
    const [schemaJson, literals] = encodeSchemaForWire(definition);
    options.signal?.throwIfAborted();
    this.check();
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send(
          {
            t: "admin",
            op: "migrate",
            args: [
              schemaJson,
              literals,
              options.allowDestructive === true,
              options.schemaOwnsDatabase === true,
              options.expectedVersion ?? null,
            ],
          },
          options.signal === undefined
            ? { mutation: true }
            : { signal: options.signal, mutation: true },
        ),
        options.signal,
      ),
    );
    return task.value as WireMigrationPlan;
  }
  /** Exports the database as a portable 1.0 snapshot byte array. */
  async exportSnapshot(options: SnapshotExportOptions = {}): Promise<Uint8Array> {
    this.check();
    options.signal?.throwIfAborted();
    return this.track(this.shared.protocol.exportSnapshot(options));
  }
  /** Streams a portable 1.0 snapshot in bounded chunks. */
  exportSnapshotStream(
    options: SnapshotExportOptions = {},
  ): AsyncGenerator<Uint8Array, void, void> {
    this.check();
    const closeAbort = ownedController();
    const linked =
      options.signal === undefined ? null : linkSignals([options.signal, closeAbort.signal]);
    const inner = this.shared.protocol.exportSnapshotStream({
      ...options,
      signal: linked === null ? closeAbort.signal : linked.signal,
    });
    const streams = this.#snapshotStreams;
    const shared = this.shared;
    const handle = {
      close: async () => {
        streams.delete(handle);
        closeAbort.abort(new ClientClosedError());
        try {
          await generator.return();
        } catch {
          /* Best-effort stream teardown on client close. */
        } finally {
          linked?.release();
        }
      },
    };
    const generator = (async function* () {
      try {
        for (;;) {
          if (shared.closing) throw new ClientClosedError();
          const next = await inner.next();
          if (next.done === true) return;
          yield next.value;
        }
      } finally {
        streams.delete(handle);
        try {
          await inner.return();
        } finally {
          linked?.release();
        }
      }
    })();
    streams.add(handle);
    return generator;
  }
  /** Replaces the database from a portable 1.0 snapshot byte array. */
  async importSnapshot(bytes: Uint8Array, options: SnapshotImportOptions = {}): Promise<void> {
    this.check();
    options.signal?.throwIfAborted();
    return this.track(this.shared.protocol.importSnapshot(bytes, options));
  }
  /** Replaces the database from a streaming portable 1.0 snapshot. */
  async importSnapshotStream(
    source: AsyncIterable<Uint8Array>,
    options: SnapshotImportOptions = {},
  ): Promise<void> {
    this.check();
    options.signal?.throwIfAborted();
    const closeAbort = ownedController();
    const linked =
      options.signal === undefined ? null : linkSignals([options.signal, closeAbort.signal]);
    const signal = linked === null ? closeAbort.signal : linked.signal;
    const streams = this.#snapshotStreams;
    let work: Promise<void> | null = null;
    const handle = {
      close: async () => {
        streams.delete(handle);
        closeAbort.abort(new ClientClosedError());
        await work?.catch(() => undefined);
      },
    };
    streams.add(handle);
    work = this.track(
      this.shared.protocol.importSnapshotStream(source, { ...options, signal }).finally(() => {
        streams.delete(handle);
        linked?.release();
      }),
    );
    return work;
  }
  close(): Promise<void> {
    if (this.#close !== null) return this.#close;
    this.shared.closing = true;
    this.#checkAbort.abort(new ClientClosedError());
    // Queued startup calls have never reached an owner; draining them needs no connection.
    if (!this.shared.protocol.connected) this.shared.protocol.close();
    this.#lifecycle.closing?.();
    return (this.#close = (async () => {
      try {
        await Promise.allSettled(
          [...this.#liveStores].flatMap((ref) => {
            const store = ref.deref();
            return store === undefined ? [] : [store.close()];
          }),
        );
        await Promise.allSettled([...this.#snapshotStreams].map((stream) => stream.close()));
        await Promise.allSettled(
          [...this.shared.cursors].flatMap((ref) => {
            const cursor = ref.deref();
            return cursor === undefined ? [] : [cursor.close()];
          }),
        );
        // Roll back any locally held uncommitted transactions before draining independent calls:
        // once closing begins, no further COMMIT can run, so rolling them back immediately
        // releases any held writer turn and lets independent or queued writes finish cleanly
        // without closing the protocol beneath them or deadlocking.
        const rollbacks: Array<Promise<unknown>> = [];
        if (this.shared.protocol.connected) {
          for (const scope of [...this.#activeTransactions]) {
            scope.active = false;
            if (!scope.rolledBack) {
              scope.rolledBack = true;
              // One that never began ends here. The others follow it out one by one.
              if (this.shared.protocol.withdrawBegin(scope.session)) continue;
              // One still waiting for its turn at the owner stops waiting: it would run nothing.
              if (scope.opening !== null) this.shared.protocol.cancel(scope.opening.seq);
              rollbacks.push(
                this.shared.protocol
                  .send({ t: "rollback", session: scope.session, retire: true })
                  .promise.catch(() => undefined),
              );
            }
          }
          if (this.shared.protocol.hasOpenDefaultTransaction) {
            rollbacks.push(
              this.shared.protocol
                .send({ t: "rollback", session: 0 })
                .promise.catch(() => undefined),
            );
          }
        }
        await Promise.allSettled([...rollbacks, ...this.shared.calls]);
      } finally {
        this.shared.protocol.close();
        await this.#lifecycle.close?.();
      }
    })());
  }
}
