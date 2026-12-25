// @vitest-environment happy-dom
import { act, createElement, StrictMode, Suspense, type ReactElement, type ReactNode } from "react";
import { createRoot, type Root } from "react-dom/client";
import { renderToString } from "react-dom/server";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import {
  useLiveQuery,
  useLiveSelector,
  useSuspenseLiveQuery,
  type RefreshableLiveExternalStore,
  type SettledLiveSnapshot,
} from "./index.js";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

/** Structural mirror of next/'s LiveSnapshot<R> without depending on @minnowdb/core. */
type NativeLiveSnapshotLike<R extends object> =
  | { readonly status: "loading"; readonly rows: readonly R[] }
  | {
      readonly status: "ready";
      readonly rows: readonly R[];
      readonly version: number;
      readonly reset: boolean;
    }
  | {
      readonly status: "error";
      readonly rows: readonly R[];
      readonly version: number | null;
      readonly error: unknown;
    };

/** Structural mirror of next/'s LiveStore<R> contract. */
interface NativeLiveStoreLike<R extends object> extends RefreshableLiveExternalStore<
  NativeLiveSnapshotLike<R>
> {
  readonly getSnapshot: () => NativeLiveSnapshotLike<R>;
  readonly subscribe: (listener: () => void) => () => void;
  readonly refresh: () => Promise<void>;
}

interface NativeRow {
  readonly id: bigint;
  readonly payload: Uint8Array;
  readonly tags: ReadonlyArray<string | null>;
}

function createNativeStoreHarness(onRefresh?: () => Promise<void>): {
  readonly store: NativeLiveStoreLike<NativeRow>;
  readonly publishReady: (rows: readonly NativeRow[], version: number, reset?: boolean) => void;
  readonly publishError: (error: unknown, resetRows?: boolean) => void;
  readonly publishLoading: () => void;
  readonly subscriberCount: () => number;
  readonly refreshCalls: () => number;
} {
  let snapshot: NativeLiveSnapshotLike<NativeRow> = Object.freeze({
    status: "loading",
    rows: Object.freeze([]),
  });
  let version: number | null = null;
  const listeners = new Set<() => void>();
  let refreshes = 0;

  const emit = (next: NativeLiveSnapshotLike<NativeRow>): void => {
    snapshot = next;
    for (const listener of [...listeners]) listener();
  };

  const store: NativeLiveStoreLike<NativeRow> = {
    getSnapshot: () => snapshot,
    subscribe: (listener) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    refresh: () => {
      refreshes += 1;
      return onRefresh !== undefined ? onRefresh() : Promise.resolve();
    },
  };

  return {
    store,
    publishReady: (rows, nextVersion, reset = false) => {
      version = nextVersion;
      emit(Object.freeze({ status: "ready", rows, version: nextVersion, reset }));
    },
    publishError: (error, resetRows = false) => {
      if (resetRows) version = null;
      emit(
        Object.freeze({
          status: "error",
          rows: resetRows ? Object.freeze([]) : snapshot.rows,
          version,
          error,
        }),
      );
    },
    publishLoading: () => {
      emit(Object.freeze({ status: "loading", rows: snapshot.rows }));
    },
    subscriberCount: () => listeners.size,
    refreshCalls: () => refreshes,
  };
}

function mount(element: ReactNode): { readonly root: Root; readonly container: HTMLElement } {
  const container = document.createElement("div");
  document.body.append(container);
  const root = createRoot(container);
  act(() => {
    root.render(element);
  });
  return { root, container };
}

function hex(bytes: Uint8Array): string {
  return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

describe("LiveStore structural and runtime compatibility", () => {
  it("drives useLiveQuery across loading -> ready -> incremental update -> error -> reset", () => {
    const harness = createNativeStoreHarness();
    const row1: NativeRow = {
      id: 9007199254740993n,
      payload: new Uint8Array([0xde, 0xad]),
      tags: ["alpha", null],
    };
    const row2: NativeRow = {
      id: 9007199254740994n,
      payload: new Uint8Array([0xbe, 0xef]),
      tags: ["beta"],
    };

    function View(): ReactElement {
      const snap = useLiveQuery(harness.store);
      expectTypeOf(snap).toEqualTypeOf<NativeLiveSnapshotLike<NativeRow>>();
      if (snap.status === "loading") {
        return createElement("span", null, `loading:${String(snap.rows.length)}`);
      }
      if (snap.status === "error") {
        const message = snap.error instanceof Error ? snap.error.message : String(snap.error);
        return createElement(
          "span",
          null,
          `error:${message}:${String(snap.version)}:${String(snap.rows.length)}`,
        );
      }
      const first = snap.rows[0];
      return createElement(
        "span",
        null,
        `ready:v${String(snap.version)}:reset=${String(snap.reset)}:${String(first?.id)}:${first ? hex(first.payload) : ""}:${String(snap.rows.length)}`,
      );
    }

    const { root, container } = mount(createElement(View));
    try {
      expect(container.textContent).toBe("loading:0");
      expect(harness.subscriberCount()).toBe(1);

      act(() => harness.publishReady([row1], 1, true));
      expect(container.textContent).toBe("ready:v1:reset=true:9007199254740993:dead:1");

      act(() => harness.publishReady([row1, row2], 2, false));
      expect(container.textContent).toBe("ready:v2:reset=false:9007199254740993:dead:2");

      act(() => harness.publishError(new Error("transient read failure")));
      expect(container.textContent).toBe("error:transient read failure:2:2");

      act(() => harness.publishError(new Error("database replaced"), true));
      expect(container.textContent).toBe("error:database replaced:null:0");
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(harness.subscriberCount()).toBe(0);
  });

  it("supports staleWhileRevalidate when switching to a cold LiveStore", () => {
    const first = createNativeStoreHarness();
    const second = createNativeStoreHarness();
    first.publishReady(
      [{ id: 9007199254740993n, payload: new Uint8Array([1]), tags: ["first"] }],
      1,
      true,
    );

    function View({ store }: { readonly store: NativeLiveStoreLike<NativeRow> }): ReactElement {
      const snap = useLiveQuery(store, { staleWhileRevalidate: true });
      return createElement("span", null, `${snap.status}:${String(snap.rows[0]?.id ?? "none")}`);
    }

    const { root, container } = mount(createElement(View, { store: first.store }));
    try {
      expect(container.textContent).toBe("ready:9007199254740993");

      // Second store is still loading; staleWhileRevalidate preserves the prior settled snapshot.
      act(() => root.render(createElement(View, { store: second.store })));
      expect(container.textContent).toBe("ready:9007199254740993");

      act(() =>
        second.publishReady(
          [{ id: 9007199254740999n, payload: new Uint8Array([2]), tags: ["second"] }],
          1,
          true,
        ),
      );
      expect(container.textContent).toBe("ready:9007199254740999");
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(first.subscriberCount()).toBe(0);
    expect(second.subscriberCount()).toBe(0);
  });

  it("suspends cold LiveStore via useSuspenseLiveQuery, deduplicates refresh, and settles on ready or error", async () => {
    let resolveReady: (() => void) | null = null;
    const readyHarness = createNativeStoreHarness(
      () =>
        new Promise<void>((resolve) => {
          resolveReady = () => {
            readyHarness.publishReady(
              [{ id: 9007199254740995n, payload: new Uint8Array([0xca, 0xfe]), tags: ["ok"] }],
              3,
              true,
            );
            resolve();
          };
        }),
    );

    function ReadyView(): ReactElement {
      const snap = useSuspenseLiveQuery(readyHarness.store);
      expectTypeOf(snap).toEqualTypeOf<SettledLiveSnapshot<NativeLiveSnapshotLike<NativeRow>>>();
      if (snap.status === "error") return createElement("span", null, "err");
      return createElement(
        "span",
        null,
        `${snap.status}:${String(snap.rows[0]?.id)}:${hex(snap.rows[0]?.payload ?? new Uint8Array())}`,
      );
    }

    const { root, container } = mount(
      createElement(
        StrictMode,
        null,
        createElement(
          Suspense,
          { fallback: createElement("span", null, "suspending") },
          createElement(ReadyView),
        ),
      ),
    );
    try {
      expect(container.textContent).toBe("suspending");
      expect(readyHarness.refreshCalls()).toBe(1);

      await act(async () => {
        resolveReady?.();
        await Promise.resolve();
      });
      expect(container.textContent).toBe("ready:9007199254740995:cafe");
      expect(readyHarness.refreshCalls()).toBe(1);
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(readyHarness.subscriberCount()).toBe(0);

    // Also verify settling into the "error" status exits Suspense cleanly.
    const errorHarness = createNativeStoreHarness(async () => {
      errorHarness.publishError(new Error("permission denied"), true);
    });
    function ErrorView(): ReactElement {
      const snap = useSuspenseLiveQuery(errorHarness.store);
      return createElement(
        "span",
        null,
        snap.status === "error" ? `settled-error:${(snap.error as Error).message}` : snap.status,
      );
    }
    const mountedError = mount(
      createElement(
        Suspense,
        { fallback: createElement("span", null, "suspending") },
        createElement(ErrorView),
      ),
    );
    try {
      await act(async () => {
        await Promise.resolve();
      });
      expect(mountedError.container.textContent).toBe("settled-error:permission denied");
    } finally {
      act(() => mountedError.root.unmount());
      mountedError.container.remove();
    }
    expect(errorHarness.subscriberCount()).toBe(0);
  });

  it("isolates re-renders in useLiveSelector for bigint and Uint8Array LiveStore slices", () => {
    const harness = createNativeStoreHarness();
    const rowA: NativeRow = {
      id: 9007199254740993n,
      payload: new Uint8Array([1, 2, 3]),
      tags: ["a"],
    };
    const rowB: NativeRow = {
      id: 9007199254740994n,
      payload: new Uint8Array([4, 5]),
      tags: ["b"],
    };
    harness.publishReady([rowA, rowB], 1, true);

    const idRender = vi.fn();
    const bytesRender = vi.fn();

    function FirstId(): ReactElement {
      const id = useLiveSelector(harness.store, {
        select: (snap) => snap.rows[0]?.id ?? null,
      });
      idRender(id);
      return createElement("span", { id: "first-id" }, String(id));
    }

    function PayloadBytes(): ReactElement {
      const bytes = useLiveSelector(harness.store, {
        select: (snap) => snap.rows[0]?.payload ?? new Uint8Array(0),
        isEqual: (prev, next) =>
          prev.length === next.length && prev.every((byte, index) => byte === next[index]),
      });
      bytesRender(hex(bytes));
      return createElement("span", { id: "bytes" }, hex(bytes));
    }

    const { root, container } = mount(
      createElement("div", null, createElement(FirstId), createElement(PayloadBytes)),
    );
    try {
      expect(container.querySelector("#first-id")?.textContent).toBe("9007199254740993");
      expect(container.querySelector("#bytes")?.textContent).toBe("010203");
      expect(idRender).toHaveBeenCalledTimes(1);
      expect(bytesRender).toHaveBeenCalledTimes(1);

      // Update row B and clone row A with identical bytes/id: neither selector re-renders.
      act(() =>
        harness.publishReady(
          [
            { id: 9007199254740993n, payload: new Uint8Array([1, 2, 3]), tags: ["a-changed"] },
            { id: 9007199254740999n, payload: new Uint8Array([9]), tags: ["b-changed"] },
          ],
          2,
          false,
        ),
      );
      expect(idRender).toHaveBeenCalledTimes(1);
      expect(bytesRender).toHaveBeenCalledTimes(1);

      // Change row A's payload only: only PayloadBytes re-renders.
      act(() =>
        harness.publishReady(
          [{ id: 9007199254740993n, payload: new Uint8Array([0x0a, 0x0b]), tags: ["a"] }, rowB],
          3,
          false,
        ),
      );
      expect(container.querySelector("#bytes")?.textContent).toBe("0a0b");
      expect(idRender).toHaveBeenCalledTimes(1);
      expect(bytesRender).toHaveBeenCalledTimes(2);
    } finally {
      act(() => root.unmount());
      container.remove();
    }
    expect(harness.subscriberCount()).toBe(0);
  });

  it("renders canonical bigint and duplicate-label rows from a real MinnowDatabase via useSuspenseLiveQuery", async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: 64 << 20,
    });
    const store = db.liveQuery<{ n: bigint; x: number }>(
      "SELECT 9007199254740993::bigint n, 1 x, 2 x",
    );
    try {
      await store.refresh();
      function Rows() {
        const snapshot = useSuspenseLiveQuery(store);
        return createElement(
          "p",
          null,
          `${String(snapshot.rows[0]?.n)}:${String(snapshot.rows[0]?.x)}`,
        );
      }
      expect(renderToString(createElement(Rows))).toBe("<p>9007199254740993:2</p>");
    } finally {
      await store.close();
      await db.close();
    }
  });
});
