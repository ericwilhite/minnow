import { linkSignals, ownedController, sharedSignal, sharedSignalCache } from "../signals.js";
import type {
  CheckIntegrityOptions,
  CorruptIndexReport,
  IntegrityReport,
  InvalidIndexReport,
  ReindexReport,
  WritePathStats,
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
  WritePathStats,
};
/** Internal 1.0 facade. ProtocolClient remains the sole sequence/retry/outcome dispatcher.
 * Live external-store binding is added on B8's runtime; public barrels are held for cutover. */
import type {
  CallOptions,
  Cursor,
  CursorOptions,
  InsertOptions,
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
import { ProtocolClient, type ProtocolTask } from "./client.js";
import { callResult, callTask, cancelledReason, type RequestBody } from "./client-call.js";
import { clientCursor } from "./client-cursor.js";
import { writeColumns } from "./client-input.js";
import { ClientClosedError } from "./errors.js";
import type { WireInputColumn } from "./frame.js";
import { localClone, refuseSharedView } from "./local-clone.js";
import {
  DEFAULT_RESULT_WINDOW_BYTES,
  type WireUpsertConflictWhere,
  type WireValue,
} from "./protocol.js";
import { decodeResult } from "./result.js";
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
  close?(): Promise<void>;
}
interface Shared {
  readonly protocol: ProtocolClient;
  readonly calls: Set<Promise<unknown>>;
  readonly cursors: Set<Cursor<unknown>>;
  closing: boolean;
  nextSession: number;
}
interface Scope {
  active: boolean;
  readonly session: number;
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

function isWireValue(value: unknown): value is WireValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string" ||
    value instanceof Date ||
    value instanceof Uint8Array
  )
    return true;
  if (Array.isArray(value)) return value.every(isWireValue);
  return false;
}

function cloneWireValue(value: WireValue): WireValue {
  if (value instanceof Uint8Array) return new Uint8Array(value);
  if (value instanceof Date) return new Date(value.getTime());
  if (Array.isArray(value)) return value.map(cloneWireValue);
  return value;
}

function normalizeConflictWhere(raw: unknown): WireUpsertConflictWhere {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw))
    throw new TypeError("upsert conflictWhere must be an object");
  const candidate = raw as { column?: unknown; operator?: unknown; value?: unknown };
  if (typeof candidate.column !== "string" || candidate.column.length === 0)
    throw new TypeError("upsert conflictWhere.column must be a non-empty string");
  if (typeof candidate.operator !== "string" || !UPSERT_CONFLICT_OPERATORS.has(candidate.operator))
    throw new TypeError(`Invalid upsert conflictWhere operator: ${String(candidate.operator)}`);
  if (!isWireValue(candidate.value))
    throw new TypeError("upsert conflictWhere.value must be a valid parameter value");
  if (
    (candidate.operator === "is" || candidate.operator === "is not") &&
    candidate.value !== null &&
    typeof candidate.value !== "boolean"
  )
    throw new TypeError(
      `upsert conflictWhere operator "${candidate.operator}" requires null or a boolean value`,
    );
  return {
    column: candidate.column,
    operator: candidate.operator as UpsertConflictOperator,
    value: cloneWireValue(candidate.value),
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

/** A data property's value, without running a getter (`writeColumns` reads each getter once). */
function dataValue(target: unknown, key: string): unknown {
  if (typeof target !== "object" || target === null) return undefined;
  const descriptor = Object.getOwnPropertyDescriptor(target, key);
  return descriptor !== undefined && "value" in descriptor ? descriptor.value : undefined;
}

/**
 * Shared memory is refused at capture on every path (local-clone.ts). A columnar write's typed
 * columns reach `localClone` as they are, but its validity masks are read and repacked by
 * `writeColumns` first, so its buffers are checked here: refused alike, never silently copied.
 */
function refuseSharedColumns(rows: WriteInput): void {
  if (Array.isArray(rows)) return;
  const columns = dataValue(rows, "columns");
  if (typeof columns !== "object" || columns === null) return;
  for (const name of Object.keys(columns)) {
    const column = dataValue(columns, name);
    refuseSharedView(column);
    refuseSharedView(dataValue(column, "values"));
    refuseSharedView(dataValue(column, "validity"));
  }
}

class ClientSql implements SqlExecutor {
  constructor(
    protected readonly shared: Shared,
    protected readonly session = 0,
    private readonly scope: Scope | null = null,
    private readonly scopeSignal?: AbortSignal,
  ) {}
  /** The transaction's composites, its own: they go with it (#84 round 4 review: in the module's
   * cache, 32 retired transactions' pairs with 32 call signals, 1,024, stayed while the signals
   * lived). */
  readonly #pairs = sharedSignalCache();
  private signal(signal?: AbortSignal): AbortSignal | undefined {
    if (this.scopeSignal === undefined) return signal;
    if (signal === undefined || signal === this.scopeSignal) return this.scopeSignal;
    // One composite per distinct pair, reused while both live (next/signals.ts), not one per
    // statement (#84 round 3 review: 512 for 512 statements of one transaction on one call signal).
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
    const cursor = clientCursor<TRow>(
      this.shared.protocol,
      sql,
      params,
      this.session,
      { ...options, ...(signal === undefined ? {} : { signal }) },
      () => {
        this.shared.cursors.delete(cursor);
        this.scope?.cursors.delete(cursor);
      },
      prepared,
      () => this.check(),
    );
    this.shared.cursors.add(cursor);
    this.scope?.cursors.add(cursor);
    return cursor;
  }
  async prepare(sql: string, options: CallOptions = {}): Promise<PreparedStatement> {
    this.check();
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
    op: "insert" | "upsert" | "update" | "delete",
    table: string,
    rows: WriteInput,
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
    refuseSharedColumns(rows);
    const prepared = writeColumns(rows);
    const rawBody = {
      t: "write" as const,
      session: this.session,
      table,
      op,
      names: prepared.names,
      columns: prepared.columns,
      rowCount: prepared.rowCount,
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
    const wireTransfer = collectColumnTransfer(input.columns);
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
  update(table: string, rows: WriteInput, options: WriteOptions = {}): Promise<Result> {
    return this.write("update", table, rows, options);
  }
  delete(table: string, rows: WriteInput, options: WriteOptions = {}): Promise<Result> {
    return this.write("delete", table, rows, options);
  }
}
export class MinnowDatabaseClient extends ClientSql implements MinnowClient {
  readonly #liveStores = new Set<{ close(): Promise<void> }>();
  readonly #snapshotStreams = new Set<{ close(): Promise<void> }>();
  readonly #activeTransactions = new Set<Scope>();
  liveQuery<R extends object = Row>(
    sql: string,
    params: readonly Param[] = [],
    options: LiveStoreOptions<R> = {},
  ): LiveStore<R> {
    this.check();
    const store = new LiveStore<R>(this.shared.protocol, sql, params, options);
    // A parameter or options getter can close the client while the store captures its source.
    if (this.shared.closing) {
      void this.track(store.close());
      throw new ClientClosedError();
    }
    const close = store.close.bind(store);
    store.close = async () => {
      try {
        await close();
      } finally {
        this.#liveStores.delete(store);
      }
    };
    this.#liveStores.add(store);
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
        await this.track(callTask(this.shared.protocol, begin, signal));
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
        // A BEGIN no owner saw opened nothing there: no ROLLBACK to send, nor a reply to wait for
        // from an owner that may never connect (#84 round 4 review: cancelled before the first
        // connection, the transaction stayed pending on its ROLLBACK).
        if (!scope.rolledBack && (begin === null || begin.sent())) {
          scope.rolledBack = true;
          try {
            await this.track(
              this.shared.protocol.send({ t: "rollback", session, retire: true }).promise,
            );
          } catch {
            /* Preserve terminal cause, including unknown effect. */
          }
        }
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
    const task = await this.track(
      callTask(
        this.shared.protocol,
        this.shared.protocol.send({ t: "admin", op: "checkIntegrity", args }),
        options.signal,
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
    // Queued startup calls have never reached an owner; draining them needs no connection.
    if (!this.shared.protocol.connected) this.shared.protocol.close();
    return (this.#close = (async () => {
      try {
        await Promise.allSettled([...this.#liveStores].map((store) => store.close()));
        await Promise.allSettled([...this.#snapshotStreams].map((stream) => stream.close()));
        await Promise.allSettled([...this.shared.cursors].map((cursor) => cursor.close()));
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
