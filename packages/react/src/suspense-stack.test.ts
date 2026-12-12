// @vitest-environment happy-dom
import { act, createElement, StrictMode, Suspense, use, type ReactNode } from "react";
import { createRoot } from "react-dom/client";
import { expect, it } from "vitest";
import { connectNativeWorkerClient } from "@minnowdb/core/client";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { installNativeOwnerWorker, type NativeWorkerScope } from "@minnowdb/core/worker/memory";
import { MinnowDialect, createKyselyLiveQueries } from "@minnowdb/kysely";
import { Kysely } from "kysely";
import { useSuspenseLiveQuery } from "./index.js";

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

function createWorkerFixture(): {
  createOwnerWorker: () => Worker;
  locks: LockManager;
} {
  interface Held {
    release: () => void;
    steal: (error: Error) => void;
  }
  interface Waiter {
    grant: () => void;
    reject: (error: Error) => void;
  }
  const held = new Map<string, Held>();
  const queues = new Map<string, Waiter[]>();
  const abortError = (message: string): Error => {
    const error = new Error(message);
    error.name = "AbortError";
    return error;
  };
  const next = (name: string): void => {
    const queue = queues.get(name);
    if (!queue || queue.length === 0) return;
    const waiter = queue.shift();
    if (!waiter) return;
    if (queue.length === 0) queues.delete(name);
    waiter.grant();
  };
  const locks = {
    request: <T>(
      name: string,
      optionsOrCallback: LockOptions | LockGrantedCallback<T>,
      maybeCallback?: LockGrantedCallback<T>,
    ): Promise<T> => {
      const options = typeof optionsOrCallback === "function" ? {} : optionsOrCallback;
      const callback = typeof optionsOrCallback === "function" ? optionsOrCallback : maybeCallback;
      if (!callback) return Promise.reject(new Error("missing callback"));
      if (options.signal?.aborted) return Promise.reject(abortError("aborted"));
      return new Promise<T>((resolve, reject) => {
        const run = () => {
          let released = false;
          let stolen: ((error: Error) => void) | null = null;
          const release = () => {
            if (released) return;
            released = true;
            if (held.get(name)?.release === release) held.delete(name);
            next(name);
          };
          held.set(name, {
            release,
            steal: (error) => {
              stolen?.(error);
              released = true;
            },
          });
          stolen = (error) => reject(error);
          Promise.resolve()
            .then(() => callback({ name, mode: options.mode ?? "exclusive" }))
            .then(
              (value) => {
                if (!released) {
                  release();
                  resolve(value);
                }
              },
              (error: unknown) => {
                if (!released) {
                  release();
                  reject(error instanceof Error ? error : new Error(String(error)));
                }
              },
            );
        };
        const current = held.get(name);
        if (!current) {
          run();
          return;
        }
        if (options.steal) {
          held.delete(name);
          current.steal(abortError("stolen"));
          run();
          return;
        }
        if (options.ifAvailable) {
          Promise.resolve(callback(null)).then(resolve, reject);
          return;
        }
        const queue = queues.get(name) ?? [];
        const waiter: Waiter = { grant: run, reject };
        queue.push(waiter);
        queues.set(name, queue);
        options.signal?.addEventListener(
          "abort",
          () => {
            const idx = queue.indexOf(waiter);
            if (idx >= 0) {
              queue.splice(idx, 1);
              reject(abortError("aborted"));
            }
          },
          { once: true },
        );
      });
    },
    query: async () => ({
      held: [...held.keys()].map((name) => ({ name, mode: "exclusive" as const })),
      pending: [...queues.entries()].flatMap(([name, q]) =>
        q.map(() => ({ name, mode: "exclusive" as const })),
      ),
    }),
  } as unknown as LockManager;

  const createOwnerWorker = (): Worker => {
    let listener: ((event: { data: unknown }) => void) | null = null;
    const scope: NativeWorkerScope = {
      onmessage: null,
      postMessage: (data) => queueMicrotask(() => listener?.({ data })),
    };
    const service = installNativeOwnerWorker(scope, () => new MemoryBackend(), {}, { locks });
    return {
      get onmessage() {
        return listener;
      },
      set onmessage(value: typeof listener) {
        listener = value;
      },
      onerror: null,
      postMessage: (data: unknown, transfer: Transferable[] = []) => {
        const copy = structuredClone(data, { transfer });
        queueMicrotask(() => scope.onmessage?.({ data: copy }));
      },
      terminate: () => {
        void service.close();
      },
    } as unknown as Worker;
  };
  return { createOwnerWorker, locks };
}

const wait = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

it.each([false, true])(
  "a Kysely live query loaded by Suspense reaches the engine once when the boundary commits later (StrictMode %s)",
  async (strict) => {
    const { createOwnerWorker, locks } = createWorkerFixture();
    const client = connectNativeWorkerClient({
      database: `react-suspense-stack-${String(strict)}`,
      locks,
      createOwnerWorker,
      openBroker: null,
      platform: { mobile: false },
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      announcements: false,
    });
    await client.ready();
    await client.execute("CREATE TABLE tickets (id INTEGER PRIMARY KEY, name TEXT)");
    await client.execute("INSERT INTO tickets VALUES (1, 'gravel'), (2, 'sand')");
    let liveOpens = 0;
    const origLiveQuery = client.liveQuery.bind(client);
    client.liveQuery = ((...args: Parameters<typeof client.liveQuery>) => {
      liveOpens += 1;
      return origLiveQuery(...args);
    }) as typeof client.liveQuery;

    const db = new Kysely<{ tickets: { id: number; name: string } }>({
      dialect: new MinnowDialect({ driver: client }),
    });
    const live = createKyselyLiveQueries({ driver: client, db });
    const tickets = live(db.selectFrom("tickets").selectAll());
    // Another query in the same boundary that is still loading, so the commit waits on it.
    let releaseOther!: () => void;
    const other = new Promise<void>((resolve) => (releaseOther = resolve));

    function Tickets(): ReactNode {
      const snapshot = useSuspenseLiveQuery(tickets, { staleWhileRevalidate: true });
      return createElement("span", null, `${String(snapshot.rows.length)} tickets`);
    }
    function Other(): ReactNode {
      use(other);
      return createElement("span", null, ", other");
    }
    const page = createElement(
      Suspense,
      { fallback: "loading" },
      createElement(Tickets),
      createElement(Other),
    );

    const container = document.createElement("div");
    document.body.append(container);
    const root = createRoot(container);
    try {
      await act(async () => root.render(strict ? createElement(StrictMode, null, page) : page));
      while (tickets.getSnapshot().status === "loading") await act(() => wait(5));
      await act(() => wait(50));
      expect(container.textContent).toBe("loading");
      expect(liveOpens).toBe(1);

      await act(async () => releaseOther());
      await act(() => wait(50));
      expect(container.textContent).toBe("2 tickets, other");
      expect(liveOpens).toBe(1);
    } finally {
      await act(async () => root.unmount());
      container.remove();
      await tickets.close();
      await live.close();
      await db.destroy();
      await client.close();
    }
  },
);
