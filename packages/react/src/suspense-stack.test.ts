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

it("real React 19 StrictMode + Suspense settles deduped createKyselyLiveQueries across idleTimeoutMs 0, 1, slow load (15ms vs 150ms), and 30000", async () => {
  const { MinnowDatabase } = await import("@minnowdb/core");
  const { MemoryBackend } = await import("@minnowdb/core/storage/memory");
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.execute("CREATE TABLE tickets (id INTEGER PRIMARY KEY, name TEXT)");
  await database.execute("INSERT INTO tickets VALUES (1, 'gravel'), (2, 'sand')");

  const baseDb = new Kysely<{ tickets: { id: number; name: string } }>({
    dialect: new MinnowDialect({ driver: database }),
  });

  try {
    const scenarios = [
      { label: "idle=0", idleTimeoutMs: 0, delayMs: 0 },
      { label: "idle=1", idleTimeoutMs: 1, delayMs: 0 },
      { label: "idle=15 slow=150", idleTimeoutMs: 15, delayMs: 150 },
      { label: "idle=30000", idleTimeoutMs: 30_000, delayMs: 0 },
    ] as const;

    for (const scenario of scenarios) {
      const db =
        scenario.delayMs > 0
          ? baseDb.withPlugin({
              transformQuery: ({ node }) => node,
              transformResult: async ({ result }) => {
                await wait(scenario.delayMs);
                return result;
              },
            })
          : baseDb;
      const live = createKyselyLiveQueries({
        driver: database,
        db,
        dedupe: true,
        idleTimeoutMs: scenario.idleTimeoutMs,
      });

      function TicketList(): ReactNode {
        const store = live(db.selectFrom("tickets").selectAll().orderBy("id"));
        const snapshot = useSuspenseLiveQuery(store);
        return createElement("span", null, `${scenario.label}:${String(snapshot.rows.length)}`);
      }

      const container = document.createElement("div");
      document.body.append(container);
      const root = createRoot(container);
      try {
        await act(async () =>
          root.render(
            createElement(
              StrictMode,
              null,
              createElement(Suspense, { fallback: "loading" }, createElement(TicketList)),
            ),
          ),
        );
        // Wait past React 19's ~300 ms Suspense fallback reveal throttle + any slow query decode.
        const deadline = Date.now() + 2_000;
        while (container.textContent !== `${scenario.label}:2` && Date.now() < deadline) {
          await act(() => wait(25));
        }
        expect(container.textContent, scenario.label).toBe(`${scenario.label}:2`);
      } finally {
        await act(async () => root.unmount());
        container.remove();
        await live.close();
      }
    }

    // Two siblings in one Suspense boundary with staggered loads (150 ms and 400 ms) at idleTimeoutMs: 1.
    const fastDb = baseDb.withPlugin({
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        await wait(150);
        return result;
      },
    });
    const slowDb = baseDb.withPlugin({
      transformQuery: ({ node }) => node,
      transformResult: async ({ result }) => {
        await wait(400);
        return result;
      },
    });
    const fastLive = createKyselyLiveQueries({
      driver: database,
      db: fastDb,
      dedupe: true,
      idleTimeoutMs: 1,
    });
    const slowLive = createKyselyLiveQueries({
      driver: database,
      db: slowDb,
      dedupe: true,
      idleTimeoutMs: 1,
    });
    function FastSibling(): ReactNode {
      const snap = useSuspenseLiveQuery(
        fastLive(fastDb.selectFrom("tickets").select(["id"]).orderBy("id")),
      );
      return createElement("span", null, `fast:${String(snap.rows.length)}`);
    }
    function SlowSibling(): ReactNode {
      const snap = useSuspenseLiveQuery(
        slowLive(slowDb.selectFrom("tickets").select(["name"]).orderBy("id")),
      );
      return createElement("span", null, `,slow:${String(snap.rows.length)}`);
    }
    const sibContainer = document.createElement("div");
    document.body.append(sibContainer);
    const sibRoot = createRoot(sibContainer);
    try {
      await act(async () =>
        sibRoot.render(
          createElement(
            StrictMode,
            null,
            createElement(
              Suspense,
              { fallback: "loading" },
              createElement(FastSibling),
              createElement(SlowSibling),
            ),
          ),
        ),
      );
      const deadline = Date.now() + 2_500;
      while (sibContainer.textContent !== "fast:2,slow:2" && Date.now() < deadline) {
        await act(() => wait(25));
      }
      expect(sibContainer.textContent).toBe("fast:2,slow:2");
    } finally {
      await act(async () => sibRoot.unmount());
      sibContainer.remove();
      await fastLive.close();
      await slowLive.close();
    }
  } finally {
    await baseDb.destroy();
    await database.close();
  }
}, 30_000);
