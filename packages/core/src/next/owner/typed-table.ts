/**
 * `typedTable()`: a schema-typed handle over one table for a 1.0 `MinnowDatabase`,
 * `MinnowDatabaseClient` or transaction. Every operation renders parameterized SQL and runs it
 * through `query()` / `execute()`, so it has no write or read semantics of its own that could
 * drift from SQL.
 */
import { dateMilliseconds } from "../../date-value.js";
import { quoteSqlIdentifier as quote } from "../../engine/sql-quote.js";
import type {
  AnyTable,
  InferInsertRow,
  InferRow,
  InferUpdateChanges,
  PrimaryKeyValue,
} from "../../engine/schema.js";
import { parseTimestamp, unixMillisFromTimestamp } from "../temporal.js";
import type { CallOptions, Param, Result, SqlExecutor } from "./api.js";

/** What `typedTable()` runs on: a `MinnowDatabase`, a `MinnowDatabaseClient`, or a transaction. */
export type TypedTableExecutor = Pick<SqlExecutor, "query" | "execute">;

type ColumnName<TTable extends AnyTable> = keyof TTable["columns"] & string;

/** Equality filters by column; `null` matches SQL NULL (`IS NULL`), `undefined` is ignored. */
export type TypedTableFilter<TTable extends AnyTable> = {
  readonly [K in ColumnName<TTable>]?: InferRow<TTable>[K] | undefined;
};

/** One sort term: a column (ascending), or a column and a direction. */
export type TypedTableOrder<TTable extends AnyTable> =
  ColumnName<TTable> | readonly [ColumnName<TTable>, "asc" | "desc"];

export interface TypedTableQueryOptions<TTable extends AnyTable> extends CallOptions {
  /** Rows whose columns equal these values (all of them). */
  readonly where?: TypedTableFilter<TTable>;
  /** Sort order; defaults to the table's key, ascending, when it has one. */
  readonly orderBy?: ReadonlyArray<TypedTableOrder<TTable>>;
  /** At most this many rows. */
  readonly limit?: number;
}

export interface TypedTableInsertOptions extends CallOptions {
  /** Skip rows whose key already exists (`ON CONFLICT (key) DO NOTHING`). */
  readonly ignoreConflicts?: boolean;
}

/** Column arrays aligned with `keys`: `changes[column][i]` is the new value for `keys[i]`. */
export type TypedTableChanges<TTable extends AnyTable> = {
  readonly [K in keyof InferUpdateChanges<TTable>]?: ReadonlyArray<InferUpdateChanges<TTable>[K]>;
};

export interface TypedTable<TTable extends AnyTable> {
  readonly definition: TTable;
  /** Inserts rows; a key that already exists fails with `UniqueViolationError` (23505). */
  insert(
    rows: ReadonlyArray<InferInsertRow<TTable>>,
    options?: TypedTableInsertOptions,
  ): Promise<Result>;
  /**
   * Inserts rows, replacing any row with the same key: `ON CONFLICT (key) DO UPDATE SET` every
   * column that is not part of the key or generated. Omitted columns take their default (or
   * NULL), as on insert. Needs a primary or unique key.
   */
  upsert(rows: ReadonlyArray<InferInsertRow<TTable>>, options?: CallOptions): Promise<Result>;
  /** Updates the rows with these keys. An `undefined` change leaves that row's column as is. */
  update(
    input: {
      readonly keys: ReadonlyArray<PrimaryKeyValue<TTable>>;
      readonly changes: TypedTableChanges<TTable>;
    },
    options?: CallOptions,
  ): Promise<Result>;
  /** Deletes the rows with these keys. */
  delete(
    input: { readonly keys: ReadonlyArray<PrimaryKeyValue<TTable>> },
    options?: CallOptions,
  ): Promise<Result>;
  /** The row with this key, or `undefined`. */
  get(key: PrimaryKeyValue<TTable>, options?: CallOptions): Promise<InferRow<TTable> | undefined>;
  /** Every row, or those matching `where`, in key order unless `orderBy` says otherwise. */
  all(options?: TypedTableQueryOptions<TTable>): Promise<Array<InferRow<TTable>>>;
}

const callOptions = (options: CallOptions | undefined): CallOptions | undefined =>
  options?.signal === undefined ? undefined : { signal: options.signal };

/**
 * A fully typed handle over one declared table: inserts require every non-nullable column without
 * a default, updates and deletes address rows by the table's key, and reads return the complete
 * inferred row shape (`column.datetime()` values as `Date`).
 *
 * ```ts
 * const people = typedTable(db, peopleTable);
 * await people.insert([{ id: 1, name: "Ada" }]);
 * const ada = await people.get(1);
 * ```
 */
export function typedTable<TTable extends AnyTable>(
  database: TypedTableExecutor,
  definition: TTable,
): TypedTable<TTable> {
  const columns = Object.entries(definition.columns);
  const columnNames = columns.map(([name]) => name);
  const datetimeColumns = new Set(
    columns.flatMap(([name, column]) => (column.type === "datetime" ? [name] : [])),
  );
  const generatedColumns = new Set(
    columns.flatMap(([name, column]) => (column.isGenerated ? [name] : [])),
  );
  const uniqueColumn = columns.find(([, column]) => column.isUnique)?.[0];
  const keyColumns: readonly string[] =
    definition.primaryKey.length > 0
      ? [...definition.primaryKey]
      : uniqueColumn === undefined
        ? []
        : [uniqueColumn];
  const table = quote(definition.name);
  const selectList = columnNames.map(quote).join(", ");

  const requireKey = (operation: string): readonly string[] => {
    if (keyColumns.length === 0) {
      throw new TypeError(`${operation} requires a table with a key: ${definition.name}`);
    }
    return keyColumns;
  };
  const keyParts = (key: unknown): unknown[] => {
    if (keyColumns.length === 1) return [key];
    if (typeof key !== "object" || key === null || key instanceof Date) {
      throw new TypeError(`A composite key for ${definition.name} must be an object`);
    }
    return keyColumns.map((name) => (key as Record<string, unknown>)[name]);
  };
  /** `"k1" = $n AND "k2" = $m`, pushing the key's parts onto `params`. */
  const keyPredicate = (key: unknown, params: Param[]): string => {
    const parts = keyParts(key);
    if (parts.some((part) => part === undefined || part === null)) {
      throw new TypeError(`A key of ${definition.name} is missing a value`);
    }
    return parts
      .map((part, index) => {
        params.push(part as Param);
        return `${quote(keyColumns[index] ?? "")} = $${String(params.length)}`;
      })
      .join(" AND ");
  };
  const keyToken = (key: unknown): string =>
    JSON.stringify(
      keyParts(key).map((part) =>
        part instanceof Date
          ? ["date", dateMilliseconds(part)]
          : typeof part === "number" || typeof part === "bigint"
            ? ["num", String(part)]
            : [typeof part, String(part)],
      ),
    );
  const assertKeys = (keys: readonly unknown[], operation: "update" | "delete"): void => {
    if (keys.length === 0) throw new TypeError(`An ${operation} needs at least one key`);
    const seen = new Set<string>();
    for (const key of keys) {
      const token = keyToken(key);
      if (seen.has(token)) throw new TypeError(`Duplicate key in ${operation}: ${token}`);
      seen.add(token);
    }
  };
  const decodeRows = (result: Result): Array<InferRow<TTable>> => {
    const rows = result.rows() as Array<Record<string, unknown>>;
    if (datetimeColumns.size > 0) {
      for (const row of rows) {
        for (const name of datetimeColumns) {
          const value = row[name];
          if (typeof value !== "string") continue;
          const micros = parseTimestamp(value);
          if (micros !== null) row[name] = new Date(unixMillisFromTimestamp(micros));
        }
      }
    }
    return rows as Array<InferRow<TTable>>;
  };

  const insert = async (
    rows: ReadonlyArray<Readonly<Record<string, unknown>>>,
    conflict: "fail" | "ignore" | "replace",
    options: CallOptions | undefined,
  ): Promise<Result> => {
    if (rows.length === 0) throw new TypeError("An insert needs at least one row");
    // Keep extra runtime keys in the column list: TypeScript excludes them, but a cast or a
    // JavaScript caller must get the engine's "column does not exist" error, not silent loss.
    const names = new Set(columnNames.filter((name) => !generatedColumns.has(name)));
    for (const row of rows) for (const name of Object.keys(row)) names.add(name);
    const insertColumns = [...names];
    const params: Param[] = [];
    const values = rows
      .map((row) => {
        const slots = insertColumns.map((name) => {
          const value = row[name];
          if (!Object.hasOwn(row, name) || value === undefined) return "DEFAULT";
          params.push(value as Param);
          return `$${String(params.length)}`;
        });
        return `(${slots.join(", ")})`;
      })
      .join(", ");
    let sql = `INSERT INTO ${table} (${insertColumns.map(quote).join(", ")}) VALUES ${values}`;
    if (conflict !== "fail") {
      const target = `(${requireKey(conflict === "replace" ? "upsert" : "ignoreConflicts")
        .map(quote)
        .join(", ")})`;
      const assignments =
        conflict === "replace"
          ? insertColumns
              .filter((name) => !keyColumns.includes(name) && !generatedColumns.has(name))
              .map((name) => `${quote(name)} = EXCLUDED.${quote(name)}`)
          : [];
      sql +=
        assignments.length === 0
          ? ` ON CONFLICT ${target} DO NOTHING`
          : ` ON CONFLICT ${target} DO UPDATE SET ${assignments.join(", ")}`;
    }
    return database.execute(sql, params, callOptions(options));
  };

  return {
    definition,
    insert: (rows, options) =>
      insert(rows, options?.ignoreConflicts === true ? "ignore" : "fail", options),
    upsert: (rows, options) => insert(rows, "replace", options),
    update: async (input, options) => {
      requireKey("update");
      assertKeys(input.keys, "update");
      const params: Param[] = [];
      const assignments: string[] = [];
      for (const [name, raw] of Object.entries(input.changes)) {
        if (raw === undefined) continue;
        const values = raw as readonly unknown[];
        if (values.length !== input.keys.length) {
          throw new TypeError(
            `Update column ${name} has ${String(values.length)} values for ${String(input.keys.length)} keys`,
          );
        }
        const branches: string[] = [];
        values.forEach((value, index) => {
          if (value === undefined) return;
          const predicate = keyPredicate(input.keys[index], params);
          params.push(value as Param);
          branches.push(`WHEN ${predicate} THEN $${String(params.length)}`);
        });
        if (branches.length > 0) {
          assignments.push(`${quote(name)} = CASE ${branches.join(" ")} ELSE ${quote(name)} END`);
        }
      }
      if (assignments.length === 0) throw new TypeError("An update needs at least one change");
      const where = input.keys.map((key) => `(${keyPredicate(key, params)})`).join(" OR ");
      return database.execute(
        `UPDATE ${table} SET ${assignments.join(", ")} WHERE ${where}`,
        params,
        callOptions(options),
      );
    },
    delete: async (input, options) => {
      requireKey("delete");
      assertKeys(input.keys, "delete");
      const params: Param[] = [];
      const where = input.keys.map((key) => `(${keyPredicate(key, params)})`).join(" OR ");
      return database.execute(`DELETE FROM ${table} WHERE ${where}`, params, callOptions(options));
    },
    get: async (key, options) => {
      requireKey("get");
      const params: Param[] = [];
      const where = keyPredicate(key, params);
      const result = await database.query(
        `SELECT ${selectList} FROM ${table} WHERE ${where} LIMIT 1`,
        params,
        callOptions(options),
      );
      return decodeRows(result)[0];
    },
    all: async (options = {}) => {
      const params: Param[] = [];
      const conditions = Object.entries(options.where ?? {}).flatMap(([name, value]) => {
        if (value === undefined) return [];
        if (value === null) return [`${quote(name)} IS NULL`];
        params.push(value);
        return [`${quote(name)} = $${String(params.length)}`];
      });
      const order = (options.orderBy ?? keyColumns).map((term) =>
        typeof term === "string"
          ? `${quote(term)} ASC`
          : `${quote(term[0])} ${term[1] === "desc" ? "DESC" : "ASC"}`,
      );
      if (
        options.limit !== undefined &&
        (!Number.isSafeInteger(options.limit) || options.limit < 0)
      ) {
        throw new RangeError("limit must be a non-negative safe integer");
      }
      const sql =
        `SELECT ${selectList} FROM ${table}` +
        (conditions.length === 0 ? "" : ` WHERE ${conditions.join(" AND ")}`) +
        (order.length === 0 ? "" : ` ORDER BY ${order.join(", ")}`) +
        (options.limit === undefined ? "" : ` LIMIT ${String(options.limit)}`);
      return decodeRows(await database.query(sql, params, callOptions(options)));
    },
  };
}
