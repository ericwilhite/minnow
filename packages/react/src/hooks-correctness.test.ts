// @vitest-environment happy-dom
import {
  Component,
  StrictMode,
  Suspense,
  act,
  createElement,
  startTransition,
  use,
  type ReactElement,
  type ReactNode,
} from "react";
import { createRoot, type Root } from "react-dom/client";
import { renderToString } from "react-dom/server";
import { describe, expect, it, vi } from "vitest";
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
  readonly label: string;
}

type Snapshot =
  | { readonly status: "loading"; readonly rows: readonly Row[] }
  | { readonly status: "ready"; readonly rows: readonly Row[]; readonly version: number }
  | { readonly status: "error"; readonly rows: readonly Row[]; readonly error: unknown };

function createTestStore(initial: Snapshot): LiveExternalStore<Snapshot> & {
  publish(next: Snapshot): void;
  subscriberCount(): number;
} {
  let snapshot = initial;
  const listeners = new Set<() => void>();
  return {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    publish: (next) => {
      snapshot = next;
      for (const listener of [...listeners]) listener();
    },
    subscriberCount: () => listeners.size,
  };
}

function mount(element: ReactNode): { root: Root; container: HTMLElement } {
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  act(() => {
    root.render(element);
  });
  return { root, container };
}

class TestErrorBoundary extends Component<
  { readonly children: ReactNode },
  { readonly error: unknown }
> {
  override state: { readonly error: unknown } = { error: null };

  static getDerivedStateFromError(error: unknown): { readonly error: unknown } {
    return { error };
  }

  override render(): ReactNode {
    if (this.state.error !== null) {
      const msg = this.state.error instanceof Error ? this.state.error.message : "unknown error";
      return createElement("span", { className: "err" }, `caught:${msg}`);
    }
    return this.props.children;
  }
}

describe("React hooks correctness and concurrent-mode invariants", () => {
  it("handles undefined and NaN selections without spurious re-renders", () => {
    const store = createTestStore({
      status: "ready",
      rows: [{ id: 1, label: "a" }],
      version: 1,
    });
    let undefRenders = 0;
    let nanRenders = 0;

    function MissingRow(): ReactElement {
      undefRenders += 1;
      const missing = useLiveSelector(store, {
        select: (s) => s.rows.find((r) => r.id === 999),
      });
      return createElement(
        "span",
        { id: "u" },
        missing === undefined ? "undefined" : missing.label,
      );
    }

    function NanValue(): ReactElement {
      nanRenders += 1;
      const n = useLiveSelector(store, {
        select: (s) => (s.rows.length > 0 ? Number.NaN : 0),
      });
      return createElement("span", { id: "n" }, String(n));
    }

    const { root, container } = mount(
      createElement("div", null, createElement(MissingRow), createElement(NanValue)),
    );
    try {
      expect(container.querySelector("#u")?.textContent).toBe("undefined");
      expect(container.querySelector("#n")?.textContent).toBe("NaN");
      expect([undefRenders, nanRenders]).toEqual([1, 1]);

      act(() => {
        store.publish({ status: "ready", rows: [{ id: 1, label: "b" }], version: 2 });
      });
      expect([undefRenders, nanRenders]).toEqual([1, 1]);

      act(() => {
        store.publish({
          status: "ready",
          rows: [
            { id: 1, label: "b" },
            { id: 999, label: "found" },
          ],
          version: 3,
        });
      });
      expect(container.querySelector("#u")?.textContent).toBe("found");
      expect([undefRenders, nanRenders]).toEqual([2, 1]);
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(store.subscriberCount()).toBe(0);
  });

  it("recovers cleanly when a selector throws on a transient snapshot", () => {
    let shouldThrow = true;
    const store = createTestStore({
      status: "ready",
      rows: [{ id: 1, label: "ok" }],
      version: 1,
    });

    function View(): ReactElement {
      const label = useLiveSelector(store, {
        select: (s) => {
          if (shouldThrow) throw new Error("selector boom");
          return s.rows[0]?.label ?? "";
        },
      });
      return createElement("span", null, `ok:${label}`);
    }

    const { root, container } = mount(
      createElement(TestErrorBoundary, { key: "try-1", children: createElement(View) }),
    );
    try {
      expect(container.textContent).toBe("caught:selector boom");

      shouldThrow = false;
      act(() => {
        root.render(
          createElement(TestErrorBoundary, { key: "try-2", children: createElement(View) }),
        );
      });
      expect(container.textContent).toBe("ok:ok");
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(store.subscriberCount()).toBe(0);
  });

  it("preserves committed selection identity across an abandoned concurrent transition", async () => {
    const store = createTestStore({
      status: "ready",
      rows: [
        { id: 1, label: "one" },
        { id: 2, label: "two" },
      ],
      version: 1,
    });

    const sameArray = (a: readonly string[], b: readonly string[]): boolean =>
      a.length === b.length && a.every((v, i) => v === b[i]);

    let releaseSuspend!: () => void;
    const suspendedPromise = new Promise<void>((resolve) => {
      releaseSuspend = resolve;
    });

    const observedRefs: Array<readonly string[]> = [];
    let itemRenders = 0;

    function Blocker({ block }: { readonly block: boolean }): ReactElement {
      if (block) use(suspendedPromise);
      return createElement("span", null, "ok");
    }

    function Derived({ targetId }: { readonly targetId: number }): ReactElement {
      itemRenders += 1;
      const labels = useLiveSelector(store, {
        select: (s) => s.rows.filter((r) => r.id === targetId).map((r) => r.label),
        isEqual: sameArray,
      });
      observedRefs.push(labels);
      return createElement("span", { id: "derived" }, labels.join(","));
    }

    function App({
      targetId,
      block,
    }: {
      readonly targetId: number;
      readonly block: boolean;
    }): ReactElement {
      return createElement(
        Suspense,
        { fallback: createElement("span", null, "fallback") },
        createElement(Derived, { targetId }),
        createElement(Blocker, { block }),
      );
    }

    const { root, container } = mount(createElement(App, { targetId: 1, block: false }));
    try {
      expect(container.querySelector("#derived")?.textContent).toBe("one");
      const committedRef = observedRefs.at(-1);
      expect(itemRenders).toBe(1);

      // Start a concurrent transition to targetId=2 that suspends in a sibling so it does NOT commit.
      await act(async () => {
        startTransition(() => {
          root.render(createElement(App, { targetId: 2, block: true }));
        });
        await Promise.resolve();
      });

      // The committed UI still shows targetId=1. Now publish an unrelated update to row 2.
      const rendersBeforeUnrelated = itemRenders;
      act(() => {
        store.publish({
          status: "ready",
          rows: [
            { id: 1, label: "one" },
            { id: 2, label: "TWO" },
          ],
          version: 2,
        });
      });

      // The committed targetId=1 view must still display "one" and keep its committed reference
      // without being poisoned by the suspended speculative render of targetId=2.
      expect(container.querySelector("#derived")?.textContent).toBe("one");
      expect(itemRenders).toBe(rendersBeforeUnrelated);
      expect(committedRef).toEqual(["one"]);

      // Now let the transition finish cleanly.
      await act(async () => {
        releaseSuspend();
        await Promise.resolve();
      });
      expect(container.querySelector("#derived")?.textContent).toBe("TWO");
    } finally {
      releaseSuspend();
      act(() => root.unmount());
      container.remove();
    }
    expect(store.subscriberCount()).toBe(0);
  });

  it("switches query stores cleanly in useLiveSelector and preserves equal derived references", () => {
    const storeA = createTestStore({
      status: "ready",
      rows: [{ id: 1, label: "same" }],
      version: 1,
    });
    const storeB = createTestStore({
      status: "ready",
      rows: [{ id: 1, label: "same" }],
      version: 1,
    });
    const storeC = createTestStore({
      status: "ready",
      rows: [{ id: 2, label: "different" }],
      version: 1,
    });

    const sameArray = (a: readonly string[], b: readonly string[]): boolean =>
      a.length === b.length && a.every((v, i) => v === b[i]);

    const refs: Array<readonly string[]> = [];
    function View({ store }: { readonly store: LiveExternalStore<Snapshot> }): ReactElement {
      const labels = useLiveSelector(store, {
        select: (s) => s.rows.map((r) => r.label),
        isEqual: sameArray,
      });
      refs.push(labels);
      return createElement("span", null, labels.join(","));
    }

    const { root, container } = mount(createElement(View, { store: storeA }));
    try {
      expect(container.textContent).toBe("same");
      expect(storeA.subscriberCount()).toBe(1);
      const refA = refs[0];

      // Switching to storeB with equal derived value preserves the previous array reference.
      act(() => root.render(createElement(View, { store: storeB })));
      expect(container.textContent).toBe("same");
      expect(storeA.subscriberCount()).toBe(0);
      expect(storeB.subscriberCount()).toBe(1);
      expect(refs.at(-1)).toBe(refA);

      // Switching to storeC updates immediately.
      act(() => root.render(createElement(View, { store: storeC })));
      expect(container.textContent).toBe("different");
      expect(storeB.subscriberCount()).toBe(0);
      expect(storeC.subscriberCount()).toBe(1);
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(storeC.subscriberCount()).toBe(0);
  });

  it("releases stale snapshot when staleWhileRevalidate is turned off and works cleanly in StrictMode", () => {
    const readyStore = createTestStore({
      status: "ready",
      rows: [{ id: 1, label: "alpha" }],
      version: 1,
    });
    const coldStore = createTestStore({ status: "loading", rows: [] });

    function View({
      store,
      swr,
    }: {
      readonly store: LiveExternalStore<Snapshot>;
      readonly swr: boolean;
    }): ReactElement {
      const snap = useLiveQuery(store, { staleWhileRevalidate: swr });
      return createElement("span", null, `${snap.status}:${snap.rows[0]?.label ?? "none"}`);
    }

    const { root, container } = mount(
      createElement(StrictMode, null, createElement(View, { store: readyStore, swr: true })),
    );
    try {
      expect(container.textContent).toBe("ready:alpha");
      expect(readyStore.subscriberCount()).toBe(1);

      // Switching to coldStore with swr=true keeps "ready:alpha".
      act(() =>
        root.render(
          createElement(StrictMode, null, createElement(View, { store: coldStore, swr: true })),
        ),
      );
      expect(container.textContent).toBe("ready:alpha");
      expect(readyStore.subscriberCount()).toBe(0);
      expect(coldStore.subscriberCount()).toBe(1);

      // Turning swr=false immediately shows coldStore's loading state and clears stale retention.
      act(() =>
        root.render(
          createElement(StrictMode, null, createElement(View, { store: coldStore, swr: false })),
        ),
      );
      expect(container.textContent).toBe("loading:none");

      // Re-enabling swr=true while still on coldStore must NOT resurrect the cleared old snapshot.
      act(() =>
        root.render(
          createElement(StrictMode, null, createElement(View, { store: coldStore, swr: true })),
        ),
      );
      expect(container.textContent).toBe("loading:none");
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(readyStore.subscriberCount()).toBe(0);
    expect(coldStore.subscriberCount()).toBe(0);
  });

  it("renders useLiveSelector during SSR without subscribing", () => {
    const subscribe = vi.fn(() => () => undefined);
    const snap: Snapshot = {
      status: "ready",
      rows: [
        { id: 1, label: "first" },
        { id: 2, label: "second" },
      ],
      version: 1,
    };
    const store: LiveExternalStore<Snapshot> = {
      getSnapshot: () => snap,
      subscribe,
    };

    function View(): ReactElement {
      const count = useLiveSelector(store, { select: (s) => s.rows.length });
      return createElement("span", null, `count:${String(count)}`);
    }

    expect(renderToString(createElement(View))).toBe("<span>count:2</span>");
    expect(subscribe).not.toHaveBeenCalled();
  });

  it("never re-suspends a mounted useSuspenseLiveQuery on reconnect, failover, or refresh()", async () => {
    let snapshot: Snapshot = { status: "loading", rows: [] };
    const listeners = new Set<() => void>();
    const waiting: Array<() => void> = [];
    let fallbackRenders = 0;

    const store: RefreshableLiveExternalStore<Snapshot> = {
      getSnapshot: () => snapshot,
      subscribe: (listener) => {
        listeners.add(listener);
        return () => {
          listeners.delete(listener);
        };
      },
      refresh: () =>
        snapshot.status === "ready"
          ? Promise.resolve()
          : new Promise<void>((resolve) => {
              waiting.push(resolve);
            }),
    };

    const emit = (next: Snapshot): void => {
      snapshot = next;
      for (const listener of [...listeners]) listener();
      if (next.status === "ready") {
        for (const resolve of waiting.splice(0)) resolve();
      }
    };

    function Fallback(): ReactElement {
      fallbackRenders += 1;
      return createElement("span", null, "fallback");
    }

    function View(): ReactElement {
      const current = useSuspenseLiveQuery(store);
      return createElement("span", null, `row:${current.rows[0]?.label ?? "empty"}`);
    }

    const { root, container } = mount(
      createElement(Suspense, { fallback: createElement(Fallback) }, createElement(View)),
    );
    try {
      expect(container.textContent).toBe("fallback");
      expect(fallbackRenders).toBe(1);

      await act(async () => {
        emit({ status: "ready", rows: [{ id: 1, label: "initial" }], version: 1 });
      });
      expect(container.textContent).toBe("row:initial");
      const fallbacksAfterInitial = fallbackRenders;

      // Simulate owner failover / reconnect / store.refresh() transitioning back to loading.
      await act(async () => {
        emit({ status: "loading", rows: [{ id: 1, label: "initial" }] });
      });
      expect(container.textContent).toBe("row:initial");
      expect(fallbackRenders).toBe(fallbacksAfterInitial);

      // Reconnect settles with updated rows seamlessly.
      await act(async () => {
        emit({ status: "ready", rows: [{ id: 1, label: "reconnected" }], version: 2 });
      });
      expect(container.textContent).toBe("row:reconnected");
      expect(fallbackRenders).toBe(fallbacksAfterInitial);
    } finally {
      await act(async () => root.unmount());
      container.remove();
    }
  });

  it("does not retain an error snapshot for staleWhileRevalidate when switching stores", () => {
    const erroredStore = createTestStore({
      status: "error",
      rows: [],
      error: new Error("boom"),
    });
    const coldStore = createTestStore({ status: "loading", rows: [] });

    function View({ store }: { readonly store: LiveExternalStore<Snapshot> }): ReactElement {
      const snap = useLiveQuery(store, { staleWhileRevalidate: true });
      return createElement("span", null, snap.status);
    }

    const { root, container } = mount(createElement(View, { store: erroredStore }));
    try {
      expect(container.textContent).toBe("error");
      act(() => root.render(createElement(View, { store: coldStore })));
      expect(container.textContent).toBe("loading");
    } finally {
      act(() => root.unmount());
      container.remove();
    }
  });
});
