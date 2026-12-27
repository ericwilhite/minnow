/**
 * The public client API: what an app, the Kysely dialect, the React hooks and the
 * devtools panel call. Every context uses it, the owner's own tab included; a context that is not
 * the owner loads this and the protocol only (no engine code).
 *
 * ## Results are columnar first
 * - A `Result` holds the transferred frames (frame.ts) as they arrived. `column()` and
 *   `columnChunks()` give typed views over those buffers without copying (except `column()` on a
 *   multi-frame result, which concatenates once and caches).
 * - A completed ordinary Result is caller-owned memory: its transferred/cloned frames and
 *   lazy views/rows are outside the engine's working-memory cap. The engine retains no pooled
 *   buffer alias. Live stores retained by the engine remain charged.
 * - Row objects, tuples and decoded JS values are built only when asked for, and cached.
 *   Rows and tuples reference the same decoded per-column values, including shared entries.
 * - JS value mapping: BIGINT → `bigint`; COUNT and SUM(int2/int4) → `number`
 *   (`WireColumnMeta.render`); NUMERIC, DATE, TIME, TIMESTAMP(TZ) (ISO, six fraction digits),
 *   INTERVAL, UUID, JSON/JSONB → `string`; REAL/DOUBLE → `number`; BYTEA → `Uint8Array`; arrays
 *   → JS arrays of these.
 *
 * ## Cancellation
 * Every call takes `signal`. Aborting sends `cancel`; the promise settles with the request's
 * terminal reply: rejected with `signal.reason` if it stopped with no effect, or resolved if it
 * finished first (a write then committed).
 *
 * ## Connection changes are mostly invisible
 * - When the owner changes, the client reconnects and resends unanswered requests; the ledger
 *   makes writes exactly-once. Prepared statements are re-prepared and subscriptions resubscribed
 *   transparently.
 * - Open transactions and cursors cannot move: they fail with `SessionLostError`. Its `effect`
 *   says what is proven: `none` (it never ran, or the ledger proves it did not commit) or
 *   `unknown` (it may have taken effect: check before retrying). A session that lost its
 *   transaction refuses every request until the app sends ROLLBACK and the owner confirms it.
 *   A retried write whose RETURNING rows were lost fails with `CommittedWithoutResultError` (it
 *   did commit). A duplicate statement of a transaction that is still open, whose RETURNING rows
 *   were lost, fails with `StatementWithoutResultError` (it takes effect only if the transaction
 *   commits).
 * - A frozen owner fails reads with `OwnerUnresponsiveError` after `unresponsiveAfterMs`, and
 *   writes in flight with `OutcomeUnknownError { reason: "unresponsive" }`: they may still commit.
 */
import type { SnapshotApi } from "./snapshot-api.js";
import type {
  CheckIntegrityOptions,
  CompactOptions,
  CompactReport,
  IntegrityReport,
  ReindexReport,
  WritePathStats as StorageStats,
} from "../access/write-path.js";
import type { Catalog as SchemaCatalog } from "../../engine/catalog.js";
import type { AnyTable, SchemaDefinition } from "../../engine/schema.js";
import type { MigrationOptions } from "./catalog-migration.js";
import type { MemoryStats, WireMigrationPlan } from "./compose.js";
import type { CatalogDescription, ExplainDescription } from "./inspection.js";
import type { PhysicalType } from "../types.js";
import type { Int128Values, Int64Values, WideCoefficients } from "../vector/vector.js";
import type { WireColumnMeta, WireValue } from "./protocol.js";
import type { LiveStoreOptions, LiveStore } from "./live-store.js";

/** A value as row access returns it. */
export type Value = null | boolean | number | bigint | string | Uint8Array | readonly Value[];
/** A value a parameter or input row may hold (protocol.ts `WireValue`). */
export type Param = WireValue;

export type Row = Record<string, Value>;

/** One primary-key column's value, as a query returns it. */
export type KeyValue = string | number | bigint | boolean | Uint8Array;
/** A primary key: its column's value, or for a composite key one value per column in key order. */
export type Key = KeyValue | readonly KeyValue[];
/** A primary key as a caller names it: `Key`, where a date or time column also takes a `Date`. */
export type KeyInput = KeyValue | Date | ReadonlyArray<KeyValue | Date>;

/**
 * One rekeyed or merged row: the key it had and the key that one statement gave it. A row rekeyed
 * twice is two changes, in commit order. Values have the type a query returns for the key column.
 */
export interface KeyChange {
  readonly table: string;
  readonly from: Key;
  readonly to: Key;
}

export interface KeyChangeOptions extends CallOptions {
  /** Told of an error the listener throws, and of an error that ends the subscription. */
  readonly onError?: (error: unknown) => void;
}

/** A validity bitmap: bit `i % 8` of byte `i >> 3`, set = valid (the `Uint32Array` words' bytes). */
export type ValidityBytes = Uint8Array;

/**
 * A zero-copy typed view of one column. Never a bare typed-array
 * union: `kind` and `repr` say how to read the values. `validity` is null when every row is valid.
 * Dates and timestamps are raw counts from `epoch`: `formatDate`, `formatTimestamp` and
 * `unixMillisFromTimestamp` convert them.
 * Views alias the result's buffers: they stay valid as long as the `Result` is reachable.
 */
export type ColumnView =
  | { readonly kind: "bool"; readonly values: Uint8Array; readonly validity: ValidityBytes | null }
  | {
      readonly kind: "int32";
      readonly bits: 16 | 32;
      readonly values: Int32Array;
      readonly validity: ValidityBytes | null;
    }
  | ({ readonly kind: "int64"; readonly validity: ValidityBytes | null } & Int64Values)
  | {
      readonly kind: "float64";
      readonly values: Float64Array;
      readonly validity: ValidityBytes | null;
    }
  | {
      readonly kind: "float32";
      readonly values: Float32Array;
      readonly validity: ValidityBytes | null;
    }
  | {
      readonly kind: "decimal";
      /** value = coefficient × 10^−scale; `scale` null means per-row `scales`. */
      readonly scale: number | null;
      readonly scales: Uint16Array | null;
      readonly coefficients: Int64Values | Int128Values | WideCoefficients;
      /** vector/vector.ts `DecimalSpecial` per row, or null when all are finite. */
      readonly specials: Uint8Array | null;
      readonly validity: ValidityBytes | null;
    }
  | {
      readonly kind: "date";
      readonly unit: "days";
      readonly epoch: "2000-01-01";
      readonly values: Int32Array;
      readonly validity: ValidityBytes | null;
    }
  | ({
      readonly kind: "time";
      readonly unit: "microseconds";
      readonly validity: ValidityBytes | null;
    } & Int64Values)
  | ({
      readonly kind: "timestamp";
      readonly zoned: boolean;
      readonly unit: "microseconds";
      readonly epoch: "2000-01-01T00:00:00Z";
      readonly validity: ValidityBytes | null;
    } & Int64Values)
  | {
      readonly kind: "interval";
      readonly months: Int32Array;
      readonly days: Int32Array;
      readonly micros: Int64Values;
      readonly validity: ValidityBytes | null;
    }
  | {
      /** UTF-8 text-like values: TEXT, JSON/JSONB (canonical text), enum labels, BYTEA, arrays (binary). */
      readonly kind: "text" | "json" | "enum" | "bytes" | "array";
      readonly encoding: "plain";
      /** Value i is `bytes[offsets[i] … offsets[i + 1])`. */
      readonly bytes: Uint8Array;
      readonly offsets: Int32Array;
      readonly validity: ValidityBytes | null;
    }
  | {
      readonly kind: "text" | "json" | "enum" | "bytes" | "array";
      readonly encoding: "dictionary";
      readonly codes: Int32Array;
      /**
       * The stream's dictionary as of this chunk (frame.ts `StreamDictionaries`): a later chunk of
       * the same result may see more entries, never different ones.
       */
      readonly dictionary: { readonly bytes: Uint8Array; readonly offsets: Int32Array };
      readonly validity: ValidityBytes | null;
    }
  | { readonly kind: "uuid"; readonly bytes: Uint8Array; readonly validity: ValidityBytes | null };

export interface ResultColumn {
  readonly name: string;
  /** PostgreSQL's type name: `integer`, `numeric(10,2)`, `timestamp with time zone`, … */
  readonly sqlType: string;
  readonly nullable: boolean;
  readonly type: PhysicalType;
}

/** The outcome of one statement. `TRow` types `rows()`; it is not checked at run time. */
export interface Result<TRow = Row> {
  /** PostgreSQL command tag word: `SELECT`, `INSERT`, `UPDATE`, `CREATE TABLE`, … */
  readonly command: string;
  readonly columns: readonly ResultColumn[];
  /** Rows held (SELECT or RETURNING). */
  readonly rowCount: number;
  /** Rows written by INSERT/UPDATE/DELETE/MERGE, else null. */
  readonly affectedRows: number | null;
  /**
   * This answer came from the request ledger: the request had already run (its reply was lost,
   * or it was delivered twice). An autocommit statement or a COMMIT had committed; a statement of a
   * transaction that is still open takes effect only if that transaction commits.
   */
  readonly replayed: boolean;
  /** One contiguous view (concatenated once if the result has several frames).
   * Duplicate labels require an ordinal; name lookup throws AmbiguousResultColumnError. */
  column(column: string | number): ColumnView;
  /** One view per frame, no copy. */
  columnChunks(column: string | number): readonly ColumnView[];
  /** The column's values decoded to JS values. Ambiguous labels require an ordinal. */
  values(column: string | number): Value[];
  /** Row objects. Duplicate column names: the last one wins; use `tuples()` instead. */
  rows(): TRow[];
  row(index: number): TRow;
  tuples(): Value[][];
  [Symbol.iterator](): Iterator<TRow>;
}

export interface CallOptions {
  readonly signal?: AbortSignal;
}

export interface CursorOptions extends CallOptions {
  /** At most this many rows per yielded result; defaults to the byte-bounded batch. */
  readonly frameRows?: number;
  /**
   * Result bytes the owner may send ahead of the consumer (the stream's window). Defaults to
   * two frames of about 1 MiB. A frame is released to the owner when the
   * iterator hands it out, so this bounds both the owner's charge and this client's backlog.
   */
  readonly prefetchBytes?: number;
}

/**
 * Rows streamed one frame at a time, with backpressure: the owner sends a frame only when the
 * consumer's window has room for it. Holds a snapshot pin until it ends; `return()` (a `break` in
 * `for await`) or `close()` releases it. Only one next() may be pending; overlap rejects
 * without retiring the active read.
 */
export interface Cursor<TRow = Row> extends AsyncIterableIterator<Result<TRow>> {
  readonly columns: Promise<readonly ResultColumn[]>;
  close(): Promise<void>;
}

/** SQL execution. A transaction and the client both implement it. */
export interface SqlExecutor {
  /**
   * Runs a SELECT that changes no data. The owner checks the planned statement kind before
   * execution and refuses `nextval()` when it runs (25006, as in a read-only transaction), so a
   * query outside any transaction whose reply is lost fails with effect `none`. Use execute for
   * DML, DDL and transaction-control SQL.
   */
  query<TRow = Row>(
    sql: string,
    params?: readonly Param[],
    options?: CallOptions,
  ): Promise<Result<TRow>>;
  /** Runs any one statement, including DML/DDL and default-session transaction control. */
  execute<TRow = Row>(
    sql: string,
    params?: readonly Param[],
    options?: CallOptions,
  ): Promise<Result<TRow>>;
  /**
   * Streams a SELECT in frames; like query(), it writes nothing. Inside a transaction its error
   * still fails the transaction.
   */
  cursor<TRow = Row>(sql: string, params?: readonly Param[], options?: CursorOptions): Cursor<TRow>;
  /** Opaque preparation. The bounded owner cache may re-plan after eviction or reconnection. */
  prepare(sql: string, options?: CallOptions): Promise<PreparedStatement>;
  insert(table: string, rows: WriteInput, options?: InsertOptions): Promise<Result>;
  upsert(table: string, rows: WriteInput, options?: UpsertOptions): Promise<Result>;
  /**
   * Rows carry the primary key plus the columns to set. To change primary keys, pass `KeyedChanges`:
   * the rows' keys apart from the new values. Two entries for one stored row are a `TypeError`, also
   * when one names it by a retired key.
   */
  update(table: string, rows: WriteInput | KeyedChanges, options?: WriteOptions): Promise<Result>;
  /** Rows carry the primary key columns only. */
  delete(table: string, keys: WriteInput, options?: WriteOptions): Promise<Result>;
  /**
   * The current key of the row that `key` names: the new key while a rekey or a merge of it is
   * still forwarded (`keyForwardRetentionMs`), else `key`. The answer has the column's own type.
   * A value the key cannot hold comes back unchanged. It does not say that a row exists: a forward
   * outlives its row. On a transaction it also sees that transaction's own rekeys, so a caller can
   * check a key before an INSERT, which refuses a retired one.
   */
  resolveKey(table: string, key: KeyInput, options?: CallOptions): Promise<KeyInput>;
  /** `resolveKey` for many keys at one snapshot, in input order; repeated keys stay repeated. */
  resolveKeys(table: string, keys: readonly KeyInput[], options?: CallOptions): Promise<KeyInput[]>;
  /**
   * Merges the row `from` into the existing row `to`, in one atomic write: every declared reference
   * to `from` moves to `to`, the row `from` goes, and its key forwards to `to`. The row `to` keeps
   * its values, except a reference of its own to `from`. Both keys follow forwards first. A repeat
   * of a finished merge, and a merge of a row into itself, change nothing. The two rows fire no
   * triggers and no ON DELETE action; rows that reference `from` fire their UPDATE triggers.
   * Throws `MissingKeyError` when either row does not exist.
   */
  mergeKey(table: string, from: KeyInput, to: KeyInput, options?: CallOptions): Promise<void>;
}

export interface PreparedStatement {
  readonly sql: string;
  readonly columns: readonly ResultColumn[];
  readonly parameters: readonly PhysicalType[];
  query<TRow = Row>(params?: readonly Param[], options?: CallOptions): Promise<Result<TRow>>;
  execute<TRow = Row>(params?: readonly Param[], options?: CallOptions): Promise<Result<TRow>>;
  cursor<TRow = Row>(params?: readonly Param[], options?: CursorOptions): Cursor<TRow>;
  /** Frees the plan on the owner. Idempotent. */
  close(): void;
}

/** Rows to write: objects, or columns of equal length. */
export type WriteInput = ReadonlyArray<Readonly<Record<string, Param>>> | ColumnarInput;

/**
 * Columns by name. Typed arrays are sent without encoding, plain arrays are encoded by the
 * client. Input is structured-cloned, never transferred: the caller's arrays stay usable, and the
 * client keeps the clone source until the reply so it can resend the write after a reconnect. Do
 * not mutate them until the call settles.
 */
export interface ColumnarInput {
  readonly columns: Readonly<
    Record<
      string,
      | readonly Param[]
      | Float64Array
      | Int32Array
      | BigInt64Array
      | {
          readonly values: Float64Array | Int32Array | BigInt64Array;
          readonly validity: ValidityBytes;
        }
    >
  >;
}

/**
 * Changes of rows named by their keys, for `update()`: `changes[column][i]` is the new value for the
 * row `keys[i]`. A key column in `changes` rekeys the row; one call may swap or shift keys.
 *
 * ```ts
 * await db.update("orders", { keys: [-1, -2], changes: { order_id: [900001, 900002] } });
 * ```
 */
export interface KeyedChanges {
  readonly keys: readonly KeyInput[];
  readonly changes: ColumnarInput["columns"];
}

export interface WriteOptions extends CallOptions {
  /** Columns to return per written row; the result holds them. */
  readonly returning?: readonly string[];
}

export interface InsertOptions extends WriteOptions {
  /** `ON CONFLICT DO NOTHING`. */
  readonly ignoreConflicts?: boolean;
}

export type UpsertConflictOperator = "=" | "<>" | "<" | "<=" | ">" | ">=" | "is" | "is not";

export interface UpsertConflictWhere {
  readonly column: string;
  readonly operator: UpsertConflictOperator;
  readonly value: Param;
}

export interface UpsertOptions extends WriteOptions {
  /**
   * Conditional guard evaluated against the existing stored row on primary-key conflict
   * (`ON CONFLICT DO UPDATE SET ... WHERE target."column" <operator> $value`).
   * Non-conflicting rows still insert; conflicting rows failing the guard are left unchanged.
   */
  readonly conflictWhere?: UpsertConflictWhere;
}

export interface TransactionOptions extends CallOptions {
  readonly readOnly?: boolean;
}

/** Statements of one transaction. Ends when the callback settles; using it later throws. */
export type Transaction = SqlExecutor;

export type ClientStatus =
  | "connecting"
  | "ready"
  /** The owner changed or stepped down; requests are queued and will be resent. */
  | "reconnecting"
  /** No answer within `unresponsiveAfterMs`; calls fail with `OwnerUnresponsiveError`. */
  | "unresponsive"
  /** A newer build owns the database: reload the page. */
  | "superseded"
  | "closed";

// Exported by name, not as aliases: declaration emit can only name a type an entry exports.
export type { SchemaCatalog, StorageStats };

export interface MinnowClient extends SqlExecutor, SnapshotApi {
  readonly status: ClientStatus;
  /** Subscribes to status transitions (`connecting`, `ready`, `reconnecting`, `unresponsive`, `superseded`, `closed`). */
  onStatusChange?(listener: (status: ClientStatus) => void): () => void;
  /** Resolves when connected to an owner (electing this page if needed). */
  ready(): Promise<void>;
  /** Commits when `body` resolves, rolls back when it rejects. Pins one snapshot throughout. */
  transaction<T>(body: (tx: Transaction) => Promise<T>, options?: TransactionOptions): Promise<T>;
  /**
   * A query kept current: re-run on the owner after each commit that may change it. The store is
   * a framework-neutral external store (`getSnapshot`, `subscribe`, `refresh`, `close`); pass it
   * to `useLiveQuery` from `@minnowdb/react`.
   */
  liveQuery<R extends object = Row>(
    sql: string,
    params?: readonly Param[],
    options?: LiveStoreOptions<R>,
  ): LiveStore<R>;
  /**
   * Calls `listener` with every rekey and merge committed from now on, in any table and by any
   * client, in commit order and each once. A change arrives no later than the live results of its
   * commit. Several commits may arrive in one call. Await it before the first write to observe. The
   * subscription outlives a reconnect and a change of owner, and then delivers what was committed
   * meanwhile; it ends with the returned function or `close()`. A key that stays in use is not
   * reported: of a shift (1 to 2, 2 to 3) only key 1 is, and of a swap neither.
   */
  onKeyChanges(
    listener: (changes: readonly KeyChange[]) => void,
    options?: KeyChangeOptions,
  ): Promise<() => Promise<void>>;
  /**
   * The schema catalog (tables, columns with stable ids, keys, constraints, views), as Kysely
   * introspection, devtools and schema tools read it.
   */
  catalog(options?: CallOptions): Promise<SchemaCatalog>;
  /** A detached description of the catalog for display: tables, columns, indexes. */
  describeCatalog(options?: CallOptions): Promise<CatalogDescription>;
  /** The lowered plan of one statement; never executes it or claims runtime measurements. */
  explain(sql: string, options?: CallOptions): Promise<ExplainDescription>;
  /** Checks extents, catalog and index validity, and (by default) index contents on the owner. */
  checkIntegrity(options?: CheckIntegrityOptions): Promise<IntegrityReport>;
  /**
   * Rebuilds standalone secondary indexes (all, a table's, or one) in one atomic DDL write.
   * Primary-key, unique-constraint and foreign-key support indexes are refused (2BP01).
   */
  reindex(tableName?: string, indexName?: string, options?: CallOptions): Promise<ReindexReport>;
  /**
   * Compacts dead/sparse row groups, refreshes table planning statistics, merges index runs, and
   * relocates high-offset extents into lower free space so backing files can physically shrink.
   */
  compact(options?: CompactOptions): Promise<CompactReport>;
  /** The owner's memory accounting: cap, use, peak, and waiting requests. */
  memoryStats(options?: CallOptions): Promise<MemoryStats>;
  /** The owner's write-path and storage accounting. */
  storageStats(options?: CallOptions): Promise<StorageStats>;
  /**
   * Applies a declarative schema migration atomically on the owner. Takes the owner's DDL writer
   * turn: do not await it inside an open transaction on the same client.
   */
  migrate(
    definition: SchemaDefinition<readonly AnyTable[]>,
    options?: MigrationOptions,
  ): Promise<WireMigrationPlan>;
  /** Waits for in-flight calls, then says `bye`; steps this page down if it hosts. */
  close(): Promise<void>;
}

/** Column metadata as the client keeps it (protocol.ts `WireColumnMeta` → `ResultColumn`). */
export const resultColumn = (meta: WireColumnMeta): ResultColumn => ({
  name: meta.name,
  sqlType: meta.sqlType,
  nullable: meta.nullable,
  type: meta.type,
});
