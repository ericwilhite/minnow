import type {
  LiveKeyOf,
  NativeKeyedLiveStore,
  NativeLiveDriver,
  NativeLiveStore,
} from "@minnowdb/core/live";
import type { Param, Result } from "@minnowdb/core";
import type {
  AbortableQueryOptions,
  CompiledQuery,
  QueryExecutor,
  QueryExecutorProvider,
} from "kysely";
import { MinnowKyselyAdapter } from "./dialect.js";
import { decodeResultRows } from "./driver.js";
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
  /**
   * Reuse one live store per compiled SQL, parameters, and live-query mode (`live`, `changes`,
   * `window`). Repeated calls return the same store reference, keeping React hooks stable.
   *
   * Because deduplicated stores are shared across callers, unsubscribe on unmount instead of
   * calling `store.close()` per consumer — calling `store.close()` closes the shared store for
   * every active subscriber. Idle stores with no active subscribers are evicted and closed
   * automatically after `idleTimeoutMs`, or immediately when `live.close()` is called.
   *
   * Setting `idleTimeoutMs` enables deduplication unless `dedupe: false` is passed explicitly.
   */
  readonly dedupe?: boolean;
  /**
   * Milliseconds an idle deduplicated store stays alive without subscribers before being evicted
   * and closed. Defaults to `30_000` when deduplication is enabled. Use `0` to close on the next
   * macrotask after the last subscriber unsubscribes (safe under React StrictMode double-mount;
   * newly created stores and unsubscribed `refresh()` loads keep a 1 s handoff grace window so
   * React 19 can commit and subscribe before eviction).
   */
  readonly idleTimeoutMs?: number;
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
): (
  result: Result<unknown>,
  compiled: CompiledQuery,
  signal?: AbortSignal,
) => Promise<readonly object[]> {
  const executor: QueryExecutor = db.getExecutor();
  const adapter: unknown = executor.adapter;
  if (!(adapter instanceof MinnowKyselyAdapter)) {
    throw new TypeError(
      "createKyselyLiveQueries: db must be a Kysely instance on the Minnow dialect",
    );
  }
  const decoding = adapter.resultDecoding;
  return async (result, compiled, signal) => {
    signal?.throwIfAborted();
    let transformed = {
      rows: decodeResultRows<Record<string, unknown>>(result as Result, decoding),
    };
    for (const plugin of executor.plugins) {
      signal?.throwIfAborted();
      transformed = await plugin.transformResult({
        result: transformed,
        queryId: compiled.queryId,
      });
    }
    signal?.throwIfAborted();
    return transformed.rows;
  };
}

const DEFAULT_IDLE_TIMEOUT_MS = 30_000;
/**
 * Minimum post-settlement handoff window after an unsubscribed `refresh()` (cold load or
 * re-suspension) so React 19 Suspense's ~300 ms fallback reveal throttle can commit and subscribe
 * before eviction, even when `idleTimeoutMs` is `0` or smaller than the reveal delay.
 */
const SUSPENSE_HANDOFF_GRACE_MS = 1_000;

interface DedupeEntry {
  readonly key: string;
  readonly store: NativeLiveStore<object>;
  readonly originalClose: () => Promise<void>;
  subscribers: number;
  hasSubscribed: boolean;
  inFlightRefreshes: number;
  refreshSettled: boolean;
  idleTimer: ReturnType<typeof setTimeout> | null;
  keepAlive: (() => void) | null;
  closed: boolean;
  closing: Promise<void> | null;
}

function bytesToHex(bytes: Uint8Array): string {
  let hex = "";
  for (const byte of bytes) {
    hex += byte.toString(16).padStart(2, "0");
  }
  return hex;
}

function encodeParam(value: Param): unknown {
  if (value === null) return ["null"];
  if (typeof value === "boolean") return ["bool", value];
  if (typeof value === "number") return ["num", Object.is(value, -0) ? "-0" : String(value)];
  if (typeof value === "bigint") return ["bigint", value.toString()];
  if (typeof value === "string") return ["str", value];
  if (value instanceof Date) {
    const time = value.getTime();
    return ["date", Number.isNaN(time) ? "NaN" : String(time)];
  }
  if (value instanceof Uint8Array) return ["bytes", bytesToHex(value)];
  return ["arr", value.map(encodeParam)];
}

function encodeOptionalString(value: string | undefined): unknown {
  return value === undefined ? ["undef"] : ["str", value];
}

function encodeOptionalNumber(value: number | undefined): unknown {
  return value === undefined ? ["undef"] : ["num", String(value)];
}

export function createKyselyLiveQueries(config: CreateKyselyLiveQueriesConfig): KyselyLiveQueries {
  if (
    config.idleTimeoutMs !== undefined &&
    (!Number.isSafeInteger(config.idleTimeoutMs) || config.idleTimeoutMs < 0)
  ) {
    throw new RangeError("Live query idleTimeoutMs must be a non-negative whole number");
  }
  const dedupe = config.dedupe ?? config.idleTimeoutMs !== undefined;
  const idleTimeoutMs = config.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS;

  const decode = config.db === undefined ? undefined : resultDecoder(config.db);
  const stores = new Set<NativeLiveStore<object>>();
  const cache = new Map<string, DedupeEntry>();
  const inFlightCloses = new Set<Promise<void>>();
  let symbolIds: Map<symbol, number> | null = null;
  let closed = false;

  const ensureOpen = () => {
    if (closed) throw new Error("Kysely live query group is closed");
  };

  const encodePropertyKey = (key: PropertyKey): unknown => {
    if (typeof key === "string") return ["str", key];
    if (typeof key === "number") return ["num", String(key)];
    symbolIds ??= new Map();
    let id = symbolIds.get(key);
    if (id === undefined) {
      id = symbolIds.size;
      symbolIds.set(key, id);
    }
    return ["sym", id];
  };

  const track = <TStore extends NativeLiveStore<object>>(store: TStore): TStore => {
    stores.add(store);
    const originalClose = store.close.bind(store);
    store.close = () => {
      stores.delete(store);
      return originalClose();
    };
    return store;
  };

  const closeEntry = (entry: DedupeEntry): Promise<void> => {
    if (entry.closing !== null) return entry.closing;
    entry.closed = true;
    if (entry.idleTimer !== null) {
      clearTimeout(entry.idleTimer);
      entry.idleTimer = null;
    }
    if (cache.get(entry.key) === entry) {
      cache.delete(entry.key);
    }
    stores.delete(entry.store);
    const keepAlive = entry.keepAlive;
    entry.keepAlive = null;
    keepAlive?.();
    const closing = entry.originalClose();
    entry.closing = closing;
    const settled = closing.catch(() => undefined);
    inFlightCloses.add(settled);
    void settled.finally(() => {
      inFlightCloses.delete(settled);
    });
    return closing;
  };

  const scheduleIdle = (entry: DedupeEntry, useGrace = false): void => {
    if (entry.closed || entry.subscribers > 0 || entry.inFlightRefreshes > 0) return;
    if (entry.idleTimer !== null) {
      clearTimeout(entry.idleTimer);
    }
    const delayMs = useGrace ? Math.max(idleTimeoutMs, SUSPENSE_HANDOFF_GRACE_MS) : idleTimeoutMs;
    entry.idleTimer = setTimeout(() => {
      entry.idleTimer = null;
      if (entry.subscribers === 0 && entry.inFlightRefreshes === 0 && !entry.closed) {
        void closeEntry(entry).catch(() => undefined);
      }
    }, delayMs);
  };

  const acquire = <TStore extends NativeLiveStore<object>>(
    key: string | undefined,
    create: () => TStore,
  ): TStore => {
    if (key === undefined) return track(create());
    const existing = cache.get(key);
    if (existing !== undefined && !existing.closed) {
      if (existing.subscribers === 0 && existing.inFlightRefreshes === 0) {
        scheduleIdle(existing, !existing.hasSubscribed || existing.refreshSettled);
      }
      return existing.store as TStore;
    }
    const store = create();
    const originalClose = store.close.bind(store);
    const originalSubscribe = store.subscribe.bind(store);
    const originalRefresh = store.refresh.bind(store);
    const entry: DedupeEntry = {
      key,
      store,
      originalClose,
      subscribers: 0,
      hasSubscribed: false,
      inFlightRefreshes: 0,
      refreshSettled: false,
      idleTimer: null,
      keepAlive: null,
      closed: false,
      closing: null,
    };
    store.close = () => closeEntry(entry);
    (store as { refresh: NativeLiveStore<object>["refresh"] }).refresh = () => {
      if (entry.closed) return originalRefresh();
      entry.inFlightRefreshes += 1;
      if (entry.idleTimer !== null) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = null;
      }
      let promise: Promise<void>;
      try {
        promise = originalRefresh();
      } catch (error) {
        entry.inFlightRefreshes -= 1;
        if (entry.inFlightRefreshes === 0 && entry.subscribers === 0) {
          scheduleIdle(entry, !entry.hasSubscribed || entry.refreshSettled);
        }
        throw error;
      }
      return promise.finally(() => {
        entry.inFlightRefreshes -= 1;
        entry.refreshSettled = true;
        if (entry.inFlightRefreshes === 0 && entry.subscribers === 0 && !entry.closed) {
          scheduleIdle(entry, true);
        }
      });
    };
    const isClosed = (): boolean => entry.closed;
    (store as { subscribe: NativeLiveStore<object>["subscribe"] }).subscribe = (listener) => {
      if (isClosed()) {
        throw new Error("Live store is closed");
      }
      const unsubscribe = originalSubscribe(listener);
      if (isClosed()) {
        unsubscribe();
        return () => undefined;
      }
      if (entry.idleTimer !== null) {
        clearTimeout(entry.idleTimer);
        entry.idleTimer = null;
      }
      entry.subscribers += 1;
      entry.hasSubscribed = true;
      entry.refreshSettled = false;
      if (entry.keepAlive === null) {
        try {
          entry.keepAlive = originalSubscribe(() => undefined);
        } catch (error) {
          entry.subscribers -= 1;
          unsubscribe();
          scheduleIdle(entry);
          throw error;
        }
      }
      let active = true;
      return () => {
        if (!active) return;
        active = false;
        unsubscribe();
        entry.subscribers -= 1;
        if (entry.subscribers === 0 && entry.inFlightRefreshes === 0 && !entry.closed) {
          // Defer idleTimeoutMs === 0 by one macrotask so React StrictMode's synchronous
          // unsubscribe -> re-subscribe cycle cancels teardown instead of throwing.
          scheduleIdle(entry);
        }
      };
    };
    cache.set(key, entry);
    stores.add(store);
    scheduleIdle(entry, true);
    return store;
  };

  const makeDecode = <TQuery extends KyselyLiveSelectable>(compiled: CompiledQuery) =>
    decode === undefined
      ? undefined
      : (result: Result<KyselyLiveRow<TQuery>>, signal?: AbortSignal) =>
          decode(result, compiled, signal) as Promise<ReadonlyArray<KyselyLiveRow<TQuery>>>;

  const live = <TQuery extends KyselyLiveSelectable>(
    query: TQuery,
  ): NativeLiveStore<KyselyLiveRow<TQuery>> => {
    ensureOpen();
    const compiled = query.compile();
    const params = kyselyQueryValues(compiled.parameters);
    const key = dedupe
      ? JSON.stringify(["plain", compiled.sql, params.map(encodeParam)])
      : undefined;
    return acquire(key, () => {
      const decodeRows = makeDecode<TQuery>(compiled);
      return config.driver.liveQuery<KyselyLiveRow<TQuery>>(
        compiled.sql,
        params,
        decodeRows === undefined ? {} : { decode: decodeRows },
      );
    });
  };

  return Object.assign(live, {
    changes: <TQuery extends KyselyLiveSelectable, TKey extends LiveKeyOf<KyselyLiveRow<TQuery>>>(
      query: TQuery,
      options: { readonly key: TKey; readonly table?: string },
    ): NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey> => {
      ensureOpen();
      const compiled = query.compile();
      const params = kyselyQueryValues(compiled.parameters);
      const key = dedupe
        ? JSON.stringify([
            "changes",
            compiled.sql,
            params.map(encodeParam),
            encodePropertyKey(options.key),
            encodeOptionalString(options.table),
          ])
        : undefined;
      return acquire(key, () => {
        const decodeRows = makeDecode<TQuery>(compiled);
        return config.driver.liveQuery<KyselyLiveRow<TQuery>>(compiled.sql, params, {
          key: options.key,
          ...(options.table === undefined ? {} : { table: options.table }),
          ...(decodeRows === undefined ? {} : { decode: decodeRows }),
        });
      }) as unknown as NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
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
      ensureOpen();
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
      const params = kyselyQueryValues(compiled.parameters);
      const key = dedupe
        ? JSON.stringify([
            "window",
            compiled.sql,
            params.map(encodeParam),
            encodePropertyKey(options.key),
            options.limit,
            encodeOptionalNumber(options.offset),
            encodeOptionalString(options.table),
          ])
        : undefined;
      return acquire(key, () => {
        const decodeRows = makeDecode<TQuery>(compiled);
        return config.driver.liveQuery<KyselyLiveRow<TQuery>>(compiled.sql, params, {
          key: options.key,
          maxRows: options.limit,
          ...(options.table === undefined ? {} : { table: options.table }),
          ...(decodeRows === undefined ? {} : { decode: decodeRows }),
        });
      }) as unknown as NativeKeyedLiveStore<KyselyLiveRow<TQuery>, TKey>;
    },
    refresh: async () => {
      ensureOpen();
      await Promise.all([...stores].map((store) => store.refresh()));
    },
    close: async () => {
      closed = true;
      for (const entry of cache.values()) {
        if (entry.idleTimer !== null) {
          clearTimeout(entry.idleTimer);
          entry.idleTimer = null;
        }
      }
      cache.clear();
      const current = [...stores];
      stores.clear();
      await Promise.all([...current.map((store) => store.close()), ...inFlightCloses]);
    },
  });
}
