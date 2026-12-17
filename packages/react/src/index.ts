import { useEffect, useMemo, useReducer, useRef, useSyncExternalStore } from "react";

/** The framework-neutral contract implemented by Minnow live and keyed queries. */
export interface LiveExternalStore<out TSnapshot> {
  readonly getSnapshot: () => TSnapshot;
  readonly subscribe: (listener: () => void) => () => void;
}

export interface RefreshableLiveExternalStore<out TSnapshot> extends LiveExternalStore<TSnapshot> {
  readonly refresh: () => Promise<void>;
}

export interface UseLiveQueryOptions {
  /** Suspend only while the query has never produced a settled snapshot. */
  readonly suspense?: boolean;
  /** Keep the previous settled snapshot while a different store performs its first load. */
  readonly staleWhileRevalidate?: boolean;
}

export interface UseLiveSelectorOptions<TSnapshot, TSelected> {
  /**
   * Derives what the component needs from the snapshot. The component re-renders only when the
   * derived value differs, as decided by `isEqual`; a snapshot change that leaves the selection
   * alone — another row updated, a version bump — is ignored. The selector runs synchronously
   * and must not capture anything that changes without re-rendering.
   */
  readonly select: (snapshot: TSnapshot) => TSelected;
  /** Compares two selections; defaults to `Object.is`. Pass a shallow comparer for derived arrays. */
  readonly isEqual?: (previous: TSelected, next: TSelected) => boolean;
}

interface StatusSnapshot {
  readonly status: "loading" | "ready" | "error";
}
export type SettledLiveSnapshot<TSnapshot> = Exclude<TSnapshot, { readonly status: "loading" }>;

interface BoundStore<TSnapshot> {
  readonly subscribe: (listener: () => void) => () => void;
  readonly getSnapshot: () => TSnapshot;
}

const refreshes = new WeakMap<object, Promise<void>>();
const refreshErrors = new WeakMap<object, unknown>();
const boundStores = new WeakMap<object, BoundStore<unknown>>();

function bindStore<TSnapshot>(query: LiveExternalStore<TSnapshot>): BoundStore<TSnapshot> {
  let bound = boundStores.get(query);
  if (bound === undefined) {
    bound = {
      subscribe: (listener: () => void) => query.subscribe(listener),
      getSnapshot: () => query.getSnapshot(),
    };
    boundStores.set(query, bound);
  }
  return bound as BoundStore<TSnapshot>;
}

function refreshOnce(store: RefreshableLiveExternalStore<unknown>): Promise<void> {
  const key = store as object;
  const existing = refreshes.get(key);
  if (existing !== undefined) return existing;
  const refresh = store.refresh();
  refreshes.set(key, refresh);
  void refresh.then(
    () => {
      if (refreshes.get(key) === refresh) refreshes.delete(key);
      refreshErrors.delete(key);
    },
    (error: unknown) => {
      if (refreshes.get(key) === refresh) refreshes.delete(key);
      let status: StatusSnapshot["status"] | undefined;
      try {
        status = (store.getSnapshot() as StatusSnapshot | null)?.status;
      } catch {
        status = "loading";
      }
      if (status === "loading") {
        refreshErrors.set(key, error);
      }
    },
  );
  return refresh;
}

function readLiveQuery<TSnapshot>(
  query: LiveExternalStore<TSnapshot>,
  suspense: boolean,
  staleWhileRevalidate: boolean,
): TSnapshot {
  const previousReady = useRef<TSnapshot | undefined>(undefined);
  const settledForQuery = useRef<{
    query: LiveExternalStore<TSnapshot>;
    snapshot: TSnapshot;
  } | null>(null);
  const [, forceErrorRender] = useReducer((count: number) => count + 1, 0);
  const bound = bindStore(query);
  const snapshot = useSyncExternalStore(bound.subscribe, bound.getSnapshot, bound.getSnapshot);
  const status = (snapshot as StatusSnapshot | null)?.status;
  const committedReady = status === "ready" ? snapshot : undefined;

  // Record the last ready snapshot only on commit so abandoned concurrent renders never poison
  // `staleWhileRevalidate` or mounted-Suspense preservation, and never retain an `"error"` snapshot
  // as the stale value when switching queries. Clear any cached refresh error once committed in a
  // settled state, and kick background refreshes for already-mounted Suspense queries from commit
  // rather than render (avoiding synchronous-store update-during-render warnings and wasted work on
  // aborted concurrent renders).
  useEffect(() => {
    if (committedReady !== undefined) {
      if (staleWhileRevalidate) {
        previousReady.current = committedReady;
      }
      if (suspense) {
        settledForQuery.current = { query, snapshot: committedReady };
      }
    } else if (!staleWhileRevalidate) {
      previousReady.current = undefined;
    }
  }, [query, suspense, staleWhileRevalidate, committedReady]);

  useEffect(() => {
    if (status !== "loading") {
      refreshErrors.delete(query);
      return;
    }
    if (!suspense) return;
    const mountedReady = settledForQuery.current;
    if (mountedReady?.query !== query) return;
    if (refreshErrors.has(query)) {
      forceErrorRender();
      return;
    }
    const refresh = (query as Partial<RefreshableLiveExternalStore<TSnapshot>>).refresh;
    if (typeof refresh !== "function") return;
    let active = true;
    try {
      void refreshOnce(query as RefreshableLiveExternalStore<unknown>).catch(() => {
        if (active && refreshErrors.has(query)) {
          forceErrorRender();
        }
      });
    } catch (error: unknown) {
      refreshErrors.set(query, error);
      forceErrorRender();
    }
    return () => {
      active = false;
    };
  }, [query, suspense, status]);

  if (status !== "loading") {
    return snapshot;
  }
  if (suspense) {
    if (refreshErrors.has(query)) {
      const error = refreshErrors.get(query);
      const retry = (query as Partial<RefreshableLiveExternalStore<TSnapshot>>).refresh;
      if (typeof retry === "function") {
        // Trigger a deduplicated background retry so a transiently failed custom store can clear
        // `refreshErrors` for a subsequent ErrorBoundary reset, while throwing synchronously keeps
        // React's immediate retry bounded (preventing infinite loops on permanently closed stores).
        try {
          void refreshOnce(query as RefreshableLiveExternalStore<unknown>).catch(() => undefined);
        } catch {
          // Synchronous refresh errors stay masked by the cached rejection thrown below.
        }
      }
      // Rethrow terminal refresh rejection synchronously so React's ErrorBoundary catches it
      // instead of re-suspending in an infinite render loop (e.g. after db.close()/store.close()).
      throw error;
    }
    // Suspense applies only while the query has never produced a settled ready snapshot: on
    // reconnect, owner failover, or `store.refresh()`, keep the mounted ready snapshot visible
    // instead of unmounting content into the fallback. The commit effect above drives the
    // background `refreshOnce()` and routes any terminal rejection to ErrorBoundary via
    // `forceErrorRender()`.
    const mountedReady = settledForQuery.current;
    if (mountedReady !== null && mountedReady.query === query) {
      return mountedReady.snapshot;
    }
    if (staleWhileRevalidate && previousReady.current !== undefined) {
      return previousReady.current;
    }
    const refresh = (query as Partial<RefreshableLiveExternalStore<TSnapshot>>).refresh;
    if (typeof refresh !== "function") {
      throw new TypeError("A suspense live query must provide refresh()");
    }
    // React Suspense consumes the thrown promise and retries this component when it settles.
    // eslint-disable-next-line @typescript-eslint/only-throw-error
    throw refreshOnce(query as RefreshableLiveExternalStore<unknown>);
  }
  if (staleWhileRevalidate && previousReady.current !== undefined) {
    return previousReady.current;
  }
  return snapshot;
}

/**
 * Read a Minnow live-query snapshot with React's concurrent-safe external-store primitive.
 * The same snapshot is used for server rendering so the hook needs no browser-only fallback.
 */
export function useLiveQuery<TSnapshot>(
  query: LiveExternalStore<TSnapshot>,
  options?: UseLiveQueryOptions,
): TSnapshot {
  return readLiveQuery(query, options?.suspense === true, options?.staleWhileRevalidate === true);
}

/** Suspense-first form whose return type excludes the cold `loading` snapshot. */
export function useSuspenseLiveQuery<TSnapshot extends StatusSnapshot>(
  query: RefreshableLiveExternalStore<TSnapshot>,
  options?: Omit<UseLiveQueryOptions, "suspense">,
): SettledLiveSnapshot<TSnapshot> {
  return readLiveQuery(
    query,
    true,
    options?.staleWhileRevalidate === true,
  ) as SettledLiveSnapshot<TSnapshot>;
}

interface SelectorCommitState<TSelected> {
  hasValue: boolean;
  value: TSelected;
}

/**
 * Read one derived value from a live-query snapshot. Where `useLiveQuery` re-renders on every
 * new snapshot, this re-renders only when the selection changes: a row count, one row by key,
 * the ids of a list whose items render themselves from the keyed rows. The selection is cached
 * per snapshot, so React's tearing check sees a stable value between store changes, and an
 * inline `select` is fine — a new function re-selects, and `isEqual` decides whether the
 * previous value stands.
 */
export function useLiveSelector<TSnapshot, TSelected>(
  query: LiveExternalStore<TSnapshot>,
  options: UseLiveSelectorOptions<TSnapshot, TSelected>,
): TSelected {
  const { select, isEqual = Object.is } = options;
  const bound = bindStore(query);
  const instRef = useRef<SelectorCommitState<TSelected> | null>(null);
  let inst: SelectorCommitState<TSelected>;
  if (instRef.current === null) {
    inst = { hasValue: false, value: undefined as TSelected };
    instRef.current = inst;
  } else {
    inst = instRef.current;
  }

  const getSelected = useMemo((): (() => TSelected) => {
    let hasMemo = false;
    let memoizedSnapshot: TSnapshot;
    let memoizedSelection: TSelected;

    return (): TSelected => {
      const nextSnapshot = bound.getSnapshot();
      if (!hasMemo) {
        const nextSelection = select(nextSnapshot);
        const resolved =
          inst.hasValue && isEqual(inst.value, nextSelection) ? inst.value : nextSelection;
        hasMemo = true;
        memoizedSnapshot = nextSnapshot;
        memoizedSelection = resolved;
        return resolved;
      }

      if (Object.is(memoizedSnapshot, nextSnapshot)) {
        return memoizedSelection;
      }

      const nextSelection = select(nextSnapshot);
      if (isEqual(memoizedSelection, nextSelection)) {
        memoizedSnapshot = nextSnapshot;
        return memoizedSelection;
      }

      memoizedSnapshot = nextSnapshot;
      memoizedSelection = nextSelection;
      return nextSelection;
    };
  }, [bound, select, isEqual, inst]);

  const value = useSyncExternalStore(bound.subscribe, getSelected, getSelected);

  useEffect(() => {
    inst.hasValue = true;
    inst.value = value;
  }, [inst, value]);

  return value;
}
