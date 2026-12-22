// @vitest-environment happy-dom
import {
  Component,
  act,
  createElement,
  StrictMode,
  Suspense,
  useEffect,
  useState,
  type ReactNode,
} from "react";
import { createRoot } from "react-dom/client";
import { expect, it, vi } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import {
  useLiveQuery,
  useLiveSelector,
  useSuspenseLiveQuery,
  type LiveExternalStore,
  type RefreshableLiveExternalStore,
} from "./index.js";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

interface Row {
  readonly id: number;
}

type Snapshot =
  | { readonly status: "loading"; readonly rows: readonly Row[] }
  | { readonly status: "ready"; readonly rows: readonly Row[] };

function createCountingStore(manual = false) {
  let opens = 0;
  let active = 0;
  const listeners = new Set<() => void>();
  let snapshot: Snapshot = { status: "loading", rows: [] };
  let pending: Promise<void> | null = null;
  const waiting: Array<() => void> = [];

  const deliver = (): void => {
    snapshot = { status: "ready", rows: [{ id: 7 }] };
    for (const listener of listeners) listener();
    for (const resolve of waiting.splice(0)) resolve();
  };

  let idleTimer: ReturnType<typeof setTimeout> | null = null;
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      if (idleTimer !== null) {
        clearTimeout(idleTimer);
        idleTimer = null;
      }
      if (listeners.size === 0 && active === 0) {
        opens += 1;
        active = 1;
      }
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
        if (listeners.size === 0 && active > 0) {
          idleTimer = setTimeout(() => {
            idleTimer = null;
            if (listeners.size === 0) active = 0;
          }, 0);
        }
      };
    },
    refresh: () => {
      if (snapshot.status === "ready") return Promise.resolve();
      if (pending !== null) return pending;
      if (active === 0) {
        opens += 1;
        active = 1;
      }
      pending = manual
        ? new Promise<void>((resolve) => waiting.push(resolve))
        : Promise.resolve().then(deliver);
      return pending;
    },
  };

  return {
    store,
    counts: () => ({ opens, active }),
    deliver,
  };
}

function Result({ query }: { query: RefreshableLiveExternalStore<Snapshot> }) {
  const snapshot = useSuspenseLiveQuery(query);
  return createElement("span", null, String(snapshot.rows[0]?.id));
}

function suspended(query: RefreshableLiveExternalStore<Snapshot>): ReactNode {
  return createElement(
    Suspense,
    { fallback: createElement("span", null, "loading") },
    createElement(Result, { query }),
  );
}

const nextTask = (): Promise<void> => new Promise((resolve) => setTimeout(resolve, 0));

it.each([false, true])(
  "loads a cold query once and hands its subscription to the commit (StrictMode %s)",
  async (strict) => {
    const fixture = createCountingStore();
    const container = document.createElement("div");
    document.body.append(container);
    const root = createRoot(container);
    try {
      await act(async () => {
        const tree = suspended(fixture.store);
        root.render(strict ? createElement(StrictMode, null, tree) : tree);
      });
      await act(nextTask);
      expect(container.textContent).toBe("7");
      expect(fixture.counts()).toEqual({ opens: 1, active: 1 });
    } finally {
      await act(async () => root.unmount());
      container.remove();
    }
    await nextTask();
    expect(fixture.counts()).toEqual({ opens: 1, active: 0 });
  },
);

it("handles an abandoned suspended render cleanly without throwing", async () => {
  const fixture = createCountingStore(true);
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  await act(async () => root.render(suspended(fixture.store)));
  expect(container.textContent).toBe("loading");
  expect(fixture.counts()).toEqual({ opens: 1, active: 1 });
  await act(async () => root.unmount());
  container.remove();
  fixture.deliver();
  await nextTask();
  expect(fixture.store.getSnapshot().status).toBe("ready");
});

class ErrorBoundary extends Component<
  { readonly children: ReactNode; readonly onError?: (error: unknown) => void },
  { readonly error: unknown }
> {
  override state: { readonly error: unknown } = { error: null };

  static getDerivedStateFromError(error: unknown): { readonly error: unknown } {
    return { error };
  }

  override componentDidCatch(error: unknown): void {
    this.props.onError?.(error);
  }

  override render(): ReactNode {
    if (this.state.error !== null) {
      const message =
        this.state.error instanceof Error ? this.state.error.message : "unknown error";
      return createElement("span", { className: "error" }, `caught:${message}`);
    }
    return this.props.children;
  }
}

it.each([false, true])(
  "settles to ErrorBoundary with bounded renders when store/db closes while suspended or mounted (StrictMode %s)",
  async (strict) => {
    const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

    // Scenario 1: real MinnowDatabase store closed before/during initial Suspense load.
    {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
      const store = db.liveQuery<{ id: number; name: string }>("SELECT id, name FROM items");
      await store.close();
      await db.close();

      let renders = 0;
      const caught: unknown[] = [];
      function View(): ReactNode {
        renders += 1;
        if (renders > 25) throw new Error("infinite render loop");
        const snapshot = useSuspenseLiveQuery(store);
        return createElement("span", null, `rows:${String(snapshot.rows.length)}`);
      }

      const container = document.createElement("div");
      document.body.append(container);
      const root = createRoot(container);
      const tree = createElement(
        ErrorBoundary,
        { onError: (error) => caught.push(error), children: null },
        createElement(
          Suspense,
          { fallback: createElement("span", null, "loading") },
          createElement(View),
        ),
      );
      try {
        await act(async () => {
          root.render(strict ? createElement(StrictMode, null, tree) : tree);
          await wait(30);
        });
        const deadline = Date.now() + 2_000;
        while (!container.textContent.startsWith("caught:") && Date.now() < deadline) {
          await act(() => wait(10));
        }
        expect(container.textContent).toBe("caught:Live store is closed");
        expect(caught.length).toBeGreaterThanOrEqual(1);
        expect(renders).toBeLessThanOrEqual(10);
      } finally {
        await act(async () => root.unmount());
        container.remove();
      }
    }

    // Scenario 2: mounted Suspense component whose store closes and notifies/re-renders.
    {
      let closed = false;
      const listeners = new Set<() => void>();
      const readySnapshot: Snapshot = { status: "ready", rows: [{ id: 1 }] };
      const loadingSnapshot: Snapshot = { status: "loading", rows: [] };
      const store: RefreshableLiveExternalStore<Snapshot> = {
        getSnapshot: () => (closed ? loadingSnapshot : readySnapshot),
        subscribe: (listener) => {
          listeners.add(listener);
          return () => {
            listeners.delete(listener);
          };
        },
        refresh: () =>
          closed ? Promise.reject(new Error("Live store is closed")) : Promise.resolve(),
      };

      let renders = 0;
      const caught: unknown[] = [];
      function View(): ReactNode {
        renders += 1;
        if (renders > 25) throw new Error("infinite render loop");
        const snapshot = useSuspenseLiveQuery(store);
        return createElement("span", null, `id:${String(snapshot.rows[0]?.id)}`);
      }

      const container = document.createElement("div");
      document.body.append(container);
      const root = createRoot(container);
      const tree = createElement(
        ErrorBoundary,
        { onError: (error) => caught.push(error), children: null },
        createElement(
          Suspense,
          { fallback: createElement("span", null, "loading") },
          createElement(View),
        ),
      );
      try {
        await act(async () => {
          root.render(strict ? createElement(StrictMode, null, tree) : tree);
        });
        expect(container.textContent).toBe("id:1");

        const rendersBeforeClose = renders;
        await act(async () => {
          closed = true;
          for (const listener of [...listeners]) listener();
          await wait(30);
        });
        const deadline = Date.now() + 2_000;
        while (!container.textContent.startsWith("caught:") && Date.now() < deadline) {
          await act(() => wait(10));
        }
        expect(container.textContent).toBe("caught:Live store is closed");
        expect(caught.length).toBeGreaterThanOrEqual(1);
        expect(renders - rendersBeforeClose).toBeLessThanOrEqual(10);
      } finally {
        await act(async () => root.unmount());
        container.remove();
      }
    }

    // Scenario 3: real MinnowDatabase store mounted, then store.close() + db.close() + re-render.
    if (!strict) {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      await db.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT)");
      await db.execute("INSERT INTO items VALUES (1, 'a')");
      const store = db.liveQuery<{ id: number; name: string }>("SELECT id, name FROM items");

      let renders = 0;
      function View({ tick }: { readonly tick: number }): ReactNode {
        renders += 1;
        if (renders > 25) throw new Error("infinite render loop");
        const snapshot = useSuspenseLiveQuery(store);
        return createElement("span", null, `rows:${String(snapshot.rows.length)}:${String(tick)}`);
      }

      const container = document.createElement("div");
      document.body.append(container);
      const root = createRoot(container);
      const renderTick = (tick: number) =>
        createElement(
          ErrorBoundary,
          { children: null },
          createElement(
            Suspense,
            { fallback: createElement("span", null, "loading") },
            createElement(View, { tick }),
          ),
        );
      try {
        await act(async () => {
          root.render(renderTick(1));
        });
        const deadline = Date.now() + 2_000;
        while (container.textContent !== "rows:1:1" && Date.now() < deadline) {
          await act(() => wait(10));
        }
        expect(container.textContent).toBe("rows:1:1");

        const rendersBeforeClose = renders;
        await store.close();
        await db.close();
        await act(async () => {
          root.render(renderTick(2));
          await wait(30);
        });
        const errorDeadline = Date.now() + 2_000;
        while (!container.textContent.startsWith("caught:") && Date.now() < errorDeadline) {
          await act(() => wait(10));
        }
        expect(container.textContent).toBe("caught:Live store is closed");
        expect(renders - rendersBeforeClose).toBeLessThanOrEqual(10);
      } finally {
        await act(async () => root.unmount());
        container.remove();
        await db.close().catch(() => undefined);
      }
    }
  },
);

it("clears cached refresh rejection when a custom store later recovers to ready", async () => {
  const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
  let snapshot: Snapshot = { status: "loading", rows: [] };
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => snapshot,
    subscribe: () => () => undefined,
    refresh: () => Promise.reject(new Error("transient failure")),
  };

  function View(): ReactNode {
    const current = useSuspenseLiveQuery(store);
    return createElement("span", null, `recovered:${String(current.rows[0]?.id)}`);
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(
        createElement(
          ErrorBoundary,
          { key: "fail", children: null },
          createElement(Suspense, { fallback: "loading" }, createElement(View)),
        ),
      );
      await wait(30);
    });
    expect(container.textContent).toBe("caught:transient failure");

    // Store recovers to ready; mounting a fresh boundary clears the cached error and renders.
    snapshot = { status: "ready", rows: [{ id: 88 }] };
    await act(async () => {
      root.render(
        createElement(
          ErrorBoundary,
          { key: "ok", children: null },
          createElement(Suspense, { fallback: "loading" }, createElement(View)),
        ),
      );
    });
    expect(container.textContent).toBe("recovered:88");
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("recovers after a single transient refresh() rejection when ErrorBoundary resets", async () => {
  const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
  let attempts = 0;
  let snapshot: Snapshot = { status: "loading", rows: [] };
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => snapshot,
    subscribe: () => () => undefined,
    refresh: () => {
      attempts += 1;
      if (attempts === 1) {
        return Promise.reject(new Error("transient network error"));
      }
      return Promise.resolve().then(() => {
        snapshot = { status: "ready", rows: [{ id: 123 }] };
      });
    },
  };

  let renders = 0;
  function View(): ReactNode {
    renders += 1;
    if (renders > 25) throw new Error("infinite render loop");
    const current = useSuspenseLiveQuery(store);
    return createElement("span", null, `recovered:${String(current.rows[0]?.id)}`);
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(
        createElement(
          ErrorBoundary,
          { key: "attempt-1", children: null },
          createElement(Suspense, { fallback: "loading" }, createElement(View)),
        ),
      );
      await wait(30);
    });
    expect(container.textContent).toBe("caught:transient network error");
    expect(attempts).toBe(2);
    expect(renders).toBeLessThanOrEqual(10);

    // Resetting the ErrorBoundary after the background retry succeeded renders the recovered rows.
    await act(async () => {
      root.render(
        createElement(
          ErrorBoundary,
          { key: "attempt-2", children: null },
          createElement(Suspense, { fallback: "loading" }, createElement(View)),
        ),
      );
      await wait(30);
    });
    expect(container.textContent).toBe("recovered:123");
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("waits for an in-flight background retry when the ErrorBoundary resets, starting no refresh during render", async () => {
  const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
  let attempts = 0;
  let rendering = false;
  let refreshedDuringRender = 0;
  let releaseRetry: () => void = () => undefined;
  let snapshot: Snapshot = { status: "loading", rows: [] };
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => snapshot,
    subscribe: () => () => undefined,
    refresh: () => {
      attempts += 1;
      if (rendering && attempts > 1) refreshedDuringRender += 1;
      if (attempts === 1) return Promise.reject(new Error("transient network error"));
      // The background retry stays in flight until the test releases it.
      return new Promise<void>((resolve) => {
        releaseRetry = () => {
          snapshot = { status: "ready", rows: [{ id: 321 }] };
          resolve();
        };
      });
    },
  };

  let renders = 0;
  function View(): ReactNode {
    renders += 1;
    if (renders > 25) throw new Error("infinite render loop");
    rendering = true;
    try {
      const current = useSuspenseLiveQuery(store);
      return createElement("span", null, `recovered:${String(current.rows[0]?.id)}`);
    } finally {
      rendering = false;
    }
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const attempt = (key: string): ReactNode =>
    createElement(
      ErrorBoundary,
      { key, children: null },
      createElement(Suspense, { fallback: "loading" }, createElement(View)),
    );
  try {
    await act(async () => {
      root.render(attempt("attempt-1"));
      await wait(30);
    });
    expect(container.textContent).toBe("caught:transient network error");
    // The background retry has started (after render) and is still running.
    expect(attempts).toBe(2);
    expect(refreshedDuringRender).toBe(0);

    // Reset while the retry is in flight: wait for it instead of rethrowing the stale error.
    await act(async () => {
      root.render(attempt("attempt-2"));
      await wait(30);
    });
    expect(container.textContent).toBe("loading");
    expect(attempts).toBe(2);

    await act(async () => {
      releaseRetry();
      await wait(30);
    });
    expect(container.textContent).toBe("recovered:321");
    expect(attempts).toBe(2);
    expect(refreshedDuringRender).toBe(0);
    expect(renders).toBeLessThanOrEqual(12);
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("caches a rejected in-flight retry and throws it to the reset ErrorBoundary", async () => {
  const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
  let attempts = 0;
  let rejectRetry: () => void = () => undefined;
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => ({ status: "loading", rows: [] }),
    subscribe: () => () => undefined,
    refresh: () => {
      attempts += 1;
      if (attempts === 1) return Promise.reject(new Error("first failure"));
      return new Promise<void>((_resolve, reject) => {
        rejectRetry = () => reject(new Error(`failure ${String(attempts)}`));
      });
    },
  };

  let renders = 0;
  function View(): ReactNode {
    renders += 1;
    if (renders > 25) throw new Error("infinite render loop");
    useSuspenseLiveQuery(store);
    return createElement("span", null, "ready");
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  const attempt = (key: string): ReactNode =>
    createElement(
      ErrorBoundary,
      { key, children: null },
      createElement(Suspense, { fallback: "loading" }, createElement(View)),
    );
  try {
    await act(async () => {
      root.render(attempt("attempt-1"));
      await wait(30);
    });
    expect(container.textContent).toBe("caught:first failure");
    expect(attempts).toBe(2);

    await act(async () => {
      root.render(attempt("attempt-2"));
      await wait(30);
    });
    expect(container.textContent).toBe("loading");

    await act(async () => {
      rejectRetry();
      await wait(30);
    });
    // The retry's rejection reaches the boundary; its own background retry is now running.
    expect(container.textContent).toBe("caught:failure 2");
    expect(attempts).toBe(3);
    expect(renders).toBeLessThanOrEqual(15);
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("supports class-based LiveExternalStore instances with prototype methods", async () => {
  class PrototypeStore
    implements LiveExternalStore<Snapshot>, RefreshableLiveExternalStore<Snapshot>
  {
    #snapshot: Snapshot = { status: "ready", rows: [{ id: 42 }] };
    readonly #listeners = new Set<() => void>();

    getSnapshot(): Snapshot {
      return this.#snapshot;
    }

    subscribe(listener: () => void): () => void {
      this.#listeners.add(listener);
      return () => {
        this.#listeners.delete(listener);
      };
    }

    refresh(): Promise<void> {
      return Promise.resolve();
    }

    publish(next: Snapshot): void {
      this.#snapshot = next;
      for (const listener of this.#listeners) listener();
    }
  }

  const store = new PrototypeStore();
  function View(): ReactNode {
    const snap = useLiveQuery(store);
    const firstId = useLiveSelector(store, { select: (s) => s.rows[0]?.id ?? -1 });
    return createElement("span", null, `${snap.status}:${String(firstId)}`);
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => root.render(createElement(View)));
    expect(container.textContent).toBe("ready:42");
    await act(async () => store.publish({ status: "ready", rows: [{ id: 99 }] }));
    expect(container.textContent).toBe("ready:99");
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("routes a mounted useSuspenseLiveQuery closed-store rejection to ErrorBoundary without flashing fallback", async () => {
  const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
  let closed = false;
  const listeners = new Set<() => void>();
  const readySnapshot: Snapshot = { status: "ready", rows: [{ id: 1 }] };
  const loadingSnapshot: Snapshot = { status: "loading", rows: [] };
  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => (closed ? loadingSnapshot : readySnapshot),
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    refresh: () => (closed ? Promise.reject(new Error("Live store is closed")) : Promise.resolve()),
  };

  let fallbackRenders = 0;
  function Fallback(): ReactNode {
    fallbackRenders += 1;
    return createElement("span", null, "loading");
  }
  function View(): ReactNode {
    const snapshot = useSuspenseLiveQuery(store);
    return createElement("span", null, `id:${String(snapshot.rows[0]?.id)}`);
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(
        createElement(
          ErrorBoundary,
          { children: null },
          createElement(Suspense, { fallback: createElement(Fallback) }, createElement(View)),
        ),
      );
    });
    expect(container.textContent).toBe("id:1");
    expect(fallbackRenders).toBe(0);

    // Transitioning to closed/loading triggers background refreshOnce() -> forceErrorRender -> ErrorBoundary
    // without ever re-suspending into the Suspense fallback.
    await act(async () => {
      closed = true;
      for (const listener of [...listeners]) listener();
      await wait(30);
    });
    const errorDeadline = Date.now() + 2_000;
    while (!container.textContent.startsWith("caught:") && Date.now() < errorDeadline) {
      await act(() => wait(10));
    }
    expect(container.textContent).toBe("caught:Live store is closed");
    expect(fallbackRenders).toBe(0);
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});

it("kicks mounted useSuspenseLiveQuery refresh from commit without render-phase side effects or warnings in StrictMode", async () => {
  const listeners = new Set<() => void>();
  let snapshot: Snapshot = { status: "ready", rows: [{ id: 1 }] };
  let refreshCalls = 0;
  let inRender = false;
  let refreshDuringRender = false;

  const store: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    refresh: () => {
      refreshCalls += 1;
      if (inRender) refreshDuringRender = true;
      // Notify listeners synchronously during refresh() — would trigger React's
      // "Cannot update a component while rendering" warning if called during render.
      snapshot = { status: "ready", rows: [{ id: 2 }] };
      for (const listener of [...listeners]) listener();
      return Promise.resolve();
    },
  };

  function View(): ReactNode {
    inRender = true;
    try {
      const current = useSuspenseLiveQuery(store);
      return createElement("span", null, `id:${String(current.rows[0]?.id)}`);
    } finally {
      inRender = false;
    }
  }

  const errorSpy = vi.spyOn(console, "error").mockImplementation(() => undefined);
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(
        createElement(
          StrictMode,
          null,
          createElement(
            ErrorBoundary,
            { children: null },
            createElement(
              Suspense,
              { fallback: createElement("span", null, "loading") },
              createElement(View),
            ),
          ),
        ),
      );
    });
    expect(container.textContent).toBe("id:1");
    expect(refreshCalls).toBe(0);

    // Transition to loading (e.g. reconnect/failover): commit effect triggers refresh() once
    // and synchronous store notification updates cleanly to id:2 with zero console.error warnings.
    await act(async () => {
      snapshot = { status: "loading", rows: [] };
      for (const listener of [...listeners]) listener();
    });
    expect(container.textContent).toBe("id:2");
    expect(refreshDuringRender).toBe(false);
    expect(refreshCalls).toBe(1);
    expect(errorSpy).not.toHaveBeenCalled();
  } finally {
    errorSpy.mockRestore();
    await act(async () => root.unmount());
    container.remove();
  }
});

it("does not trip ErrorBoundary when a replaced store closes before Suspense child subscribes (R2 P1-3)", async () => {
  const closedError = Object.assign(new Error("Live store is closed"), {
    name: "ClientClosedError",
    code: "MINNOW_CLIENT_CLOSED",
  });
  let closedA = false;
  let subscribeCallsA = 0;
  const loadingSnap: Snapshot = { status: "loading", rows: [] };
  const readySnapA: Snapshot = { status: "ready", rows: [{ id: 1 }] };
  const readySnapB: Snapshot = { status: "ready", rows: [{ id: 2 }] };
  const storeA: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => (closedA ? loadingSnap : readySnapA),
    subscribe: () => {
      subscribeCallsA += 1;
      if (closedA) throw closedError;
      return () => undefined;
    },
    refresh: () => (closedA ? Promise.reject(closedError) : Promise.resolve()),
  };
  const storeB: RefreshableLiveExternalStore<Snapshot> = {
    getSnapshot: () => readySnapB,
    subscribe: () => () => undefined,
    refresh: () => Promise.resolve(),
  };

  // (a) Sibling passive effect closes storeA and schedules switching to storeB BEFORE the
  // Suspense child's `useSyncExternalStore` passive mount effect flushes, so `storeA.subscribe()`
  // actually throws `MINNOW_CLIENT_CLOSED` during the handoff without tripping the ErrorBoundary.
  const caughtSuspense: unknown[] = [];
  function Closer({ onSwitch }: { onSwitch: () => void }): ReactNode {
    useEffect(() => {
      closedA = true;
      onSwitch();
    }, [onSwitch]);
    return null;
  }
  function View({ store }: { store: RefreshableLiveExternalStore<Snapshot> }): ReactNode {
    const snap = useSuspenseLiveQuery(store);
    return createElement("span", null, `id:${String(snap.rows[0]?.id)}`);
  }
  function Harness(): ReactNode {
    const [active, setActive] = useState<RefreshableLiveExternalStore<Snapshot>>(storeA);
    return createElement(
      ErrorBoundary,
      { onError: (error) => caughtSuspense.push(error), children: null },
      createElement(Closer, { onSwitch: () => setActive(storeB) }),
      createElement(
        Suspense,
        { fallback: createElement("span", null, "loading") },
        createElement(View, { store: active }),
      ),
    );
  }

  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  try {
    await act(async () => {
      root.render(createElement(Harness));
    });
    expect(subscribeCallsA).toBe(1);
    expect(caughtSuspense).toEqual([]);
    expect(container.textContent).toBe("id:2");

    // (b) Non-Suspense `useLiveQuery(closedStore)` and `useLiveSelector(closedStore, ...)` must
    // still throw `ClientClosedError` instead of silently swallowing it.
    const errorSpy = vi.spyOn(console, "error").mockImplementation(() => undefined);
    try {
      const caughtPlain: unknown[] = [];
      function PlainView({ store }: { store: RefreshableLiveExternalStore<Snapshot> }): ReactNode {
        const snap = useLiveQuery(store);
        return createElement("span", null, snap.status);
      }
      await act(async () => {
        root.render(
          createElement(
            ErrorBoundary,
            { key: "plain", onError: (error) => caughtPlain.push(error), children: null },
            createElement(PlainView, { store: storeA }),
          ),
        );
      });
      expect(container.textContent).toBe("caught:Live store is closed");
      expect(caughtPlain).toEqual([closedError]);

      const caughtSelector: unknown[] = [];
      function SelectorView({
        store,
      }: {
        store: RefreshableLiveExternalStore<Snapshot>;
      }): ReactNode {
        const status = useLiveSelector(store, { select: (s) => s.status });
        return createElement("span", null, status);
      }
      await act(async () => {
        root.render(
          createElement(
            ErrorBoundary,
            { key: "selector", onError: (error) => caughtSelector.push(error), children: null },
            createElement(SelectorView, { store: storeA }),
          ),
        );
      });
      expect(container.textContent).toBe("caught:Live store is closed");
      expect(caughtSelector).toEqual([closedError]);
    } finally {
      errorSpy.mockRestore();
    }
  } finally {
    await act(async () => root.unmount());
    container.remove();
  }
});
