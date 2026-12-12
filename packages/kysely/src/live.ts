import type {
  LiveKeyOf,
  NativeKeyedLiveStore,
  NativeLiveDriver,
  NativeLiveStore,
} from "@minnowdb/core/live";
import type { Result } from "@minnowdb/core";
import type {
  AbortableQueryOptions,
  CompiledQuery,
  QueryExecutor,
  QueryExecutorProvider,
} from "kysely";
import { MinnowKyselyAdapter } from "./dialect.js";
import { decodedRows } from "./driver.js";
import { kyselyQueryValues } from "./query-values.js";

/** The public Kysely SELECT surface the live wrapper consumes. */
export interface KyselyLiveSelectable {
  compile(): CompiledQuery;
  execute(options?: AbortableQueryOptions): Promise<readonly object[]>;
}

export interface KyselyWindowSelectable extends KyselyLiveSelectable {
  limit(limit: number): KyselyWindowSelectable;
  offset(offset: number): KyselyWindowSelectable;
}

export type KyselyLiveRow<TQuery extends KyselyLiveSelectable> = Awaited<
  ReturnType<TQuery["execute"]>
>[number];

export interface CreateKyselyLiveQueriesConfig {
  /** An in-thread Minnow database or worker-backed client. */
  readonly driver: NativeLiveDriver;
  /**
   * The Kysely instance the live queries are built from. With it, the engine delivers a changed
   * result to the page and the wrapper decodes it the way the dialect would — its result
   * decoding, then every plugin's `transformResult` — so a change costs one execution in the
   * engine and one transfer, with no round trip back to re-execute.
   */
  readonly db?: QueryExecutorProvider;
}

/** Callable wrapper; Kysely's `$call(live)` and direct `live(query)` are equivalent. */
export interface KyselyLiveQueries {
  <TQuery extends KyselyLiveSelectable>(query: TQuery): NativeLiveStore<KyselyLiveRow<TQuery>>;
  changes<TQuery extends KyselyLiveSelectable, TKey extends LiveKeyOf<KyselyLiveRow<TQuery>>>(
    query: TQuery,
    options: { readonly key: TKey; readonly table?: string },
  ): NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
  window<TQuery extends KyselyWindowSelectable, TKey extends LiveKeyOf<KyselyLiveRow<TQuery>>>(
    query: TQuery,
    options: {
      readonly key: TKey;
      readonly limit: number;
      readonly offset?: number;
      readonly table?: string;
    },
  ): NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
  refresh(): Promise<void>;
  close(): Promise<void>;
}

/** The dialect's decoding and plugin chain, resolved once from the Kysely instance. */
function resultDecoder(
  db: QueryExecutorProvider,
): (result: Result<unknown>, compiled: CompiledQuery) => Promise<readonly object[]> {
  const executor: QueryExecutor = db.getExecutor();
  const adapter: unknown = executor.adapter;
  if (!(adapter instanceof MinnowKyselyAdapter)) {
    throw new TypeError(
      "createKyselyLiveQueries: db must be a Kysely instance on the Minnow dialect",
    );
  }
  const decoding = adapter.resultDecoding;
  return async (result, compiled) => {
    let transformed = {
      rows: decodedRows<Record<string, unknown>>(
        result.rows() as ReadonlyArray<Record<string, import("@minnowdb/core").Value>>,
        result.columns,
        decoding,
      ),
    };
    for (const plugin of executor.plugins) {
      transformed = await plugin.transformResult({
        result: transformed,
        queryId: compiled.queryId,
      });
    }
    return transformed.rows;
  };
}

export function createKyselyLiveQueries(config: CreateKyselyLiveQueriesConfig): KyselyLiveQueries {
  const decode = config.db === undefined ? undefined : resultDecoder(config.db);
  const stores = new Set<NativeLiveStore<object>>();

  const track = <TStore extends NativeLiveStore<object>>(store: TStore): TStore => {
    stores.add(store);
    return store;
  };

  const makeDecode = <TQuery extends KyselyLiveSelectable>(compiled: CompiledQuery) =>
    decode === undefined
      ? undefined
      : (result: Result<KyselyLiveRow<TQuery>>) =>
          decode(result, compiled) as Promise<ReadonlyArray<KyselyLiveRow<TQuery>>>;

  const live = <TQuery extends KyselyLiveSelectable>(
    query: TQuery,
  ): NativeLiveStore<KyselyLiveRow<TQuery>> => {
    const compiled = query.compile();
    const decodeRows = makeDecode<TQuery>(compiled);
    return track(
      config.driver.liveQuery<KyselyLiveRow<TQuery>>(
        compiled.sql,
        kyselyQueryValues(compiled.parameters),
        decodeRows === undefined ? {} : { decode: decodeRows },
      ),
    );
  };

  return Object.assign(live, {
    changes: <TQuery extends KyselyLiveSelectable, TKey extends LiveKeyOf<KyselyLiveRow<TQuery>>>(
      query: TQuery,
      options: { readonly key: TKey; readonly table?: string },
    ): NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey> => {
      const compiled = query.compile();
      const decodeRows = makeDecode<TQuery>(compiled);
      return track(
        config.driver.liveQuery<KyselyLiveRow<TQuery>>(
          compiled.sql,
          kyselyQueryValues(compiled.parameters),
          {
            key: options.key,
            ...(options.table === undefined ? {} : { table: options.table }),
            ...(decodeRows === undefined ? {} : { decode: decodeRows }),
          },
        ),
      ) as unknown as NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
    },
    window: <TQuery extends KyselyWindowSelectable, TKey extends LiveKeyOf<KyselyLiveRow<TQuery>>>(
      query: TQuery,
      options: {
        readonly key: TKey;
        readonly limit: number;
        readonly offset?: number;
        readonly table?: string;
      },
    ): NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey> => {
      if (!Number.isSafeInteger(options.limit) || options.limit <= 0) {
        throw new RangeError("Live query window limit must be a positive whole number");
      }
      if (
        options.offset !== undefined &&
        (!Number.isSafeInteger(options.offset) || options.offset < 0)
      ) {
        throw new RangeError("Live query window offset must be a non-negative whole number");
      }
      const root = query.compile().query;
      if (
        root.kind !== "SelectQueryNode" ||
        root.orderBy === undefined ||
        root.orderBy.items.length === 0
      ) {
        throw new TypeError("Windowed live queries require a top-level ORDER BY");
      }
      let windowed = query.limit(options.limit);
      if (options.offset !== undefined) windowed = windowed.offset(options.offset);
      const compiled = windowed.compile();
      const decodeRows = makeDecode<TQuery>(compiled);
      return track(
        config.driver.liveQuery<KyselyLiveRow<TQuery>>(
          compiled.sql,
          kyselyQueryValues(compiled.parameters),
          {
            key: options.key,
            maxRows: options.limit,
            ...(options.table === undefined ? {} : { table: options.table }),
            ...(decodeRows === undefined ? {} : { decode: decodeRows }),
          },
        ),
      ) as unknown as NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
    },
    refresh: async () => {
      await Promise.all([...stores].map((store) => store.refresh()));
    },
    close: async () => {
      const current = [...stores];
      stores.clear();
      await Promise.all(current.map((store) => store.close()));
    },
  });
}
