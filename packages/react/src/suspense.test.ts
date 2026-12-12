// @vitest-environment happy-dom
import { act, createElement, StrictMode, Suspense, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { expect, it } from "vitest";
import { useSuspenseLiveQuery, type RefreshableLiveExternalStore } from "./index.js";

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
