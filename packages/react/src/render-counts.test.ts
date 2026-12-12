// @vitest-environment happy-dom
/**
 * What one commit costs a React tree reading live queries through a worker client: renders,
 * and client-side SQL calls. Counted rather than timed, so a regression that re-renders on an
 * unrelated commit, renders twice for one, or sends the query back to the worker to execute
 * again fails here whatever the machine's speed.
 */
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it } from "vitest";
import { connectNativeWorkerClient, type MinnowDatabaseClient } from "@minnowdb/core/client";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { installNativeOwnerWorker, type NativeWorkerScope } from "@minnowdb/core/worker/memory";
import { useLiveQuery, useLiveSelector } from "./index.js";

interface Row {
  readonly id: number;
  readonly label: string;
}

async function until(check: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 400; attempt += 1) {
    if (check()) return;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  throw new Error("timed out");
}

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

/** Gives the channel time to deliver anything a commit could still have caused. */
async function settle(client: MinnowDatabaseClient): Promise<void> {
  await client.describeCatalog();
  await new Promise((resolve) => setTimeout(resolve, 30));
  await client.describeCatalog();
}

describe("live query renders through a worker client", () => {
  it("renders once per visible commit, never for an unrelated one, and never re-executes", async () => {
    (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = false;
    const { createOwnerWorker, locks } = createWorkerFixture();
    const client = connectNativeWorkerClient({
      database: "react-render-counts",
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
    await client.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT, shelf INTEGER)");
    await client.execute("CREATE TABLE other (id INTEGER PRIMARY KEY, note TEXT)");
    await client.execute(
      "INSERT INTO items VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 1), (4, 'z', 2), (5, 'y', 2)",
    );

    let queryCalls = 0;
    const origQuery = client.query.bind(client);
    client.query = (...args: Parameters<typeof client.query>) => {
      queryCalls += 1;
      return origQuery(...args);
    };

    const sql = "SELECT id, label FROM items WHERE shelf = 1 ORDER BY id";
    const list = client.liveQuery<Row>(sql, [], { key: "id" });
    let listRenders = 0;
    let rowRenders = 0;
    let lastLabels = "";
    function List(): ReturnType<typeof createElement> {
      listRenders += 1;
      const snapshot = useLiveQuery(list);
      lastLabels = snapshot.rows.map((row) => row.label).join(",");
      return createElement("span");
    }
    function SecondRow(): ReturnType<typeof createElement> {
      rowRenders += 1;
      useLiveSelector(list, { select: (snapshot) => snapshot.rows.find((row) => row.id === 2) });
      return createElement("span");
    }
    const root = createRoot(document.createElement("div"));
    root.render(createElement("div", null, createElement(List), createElement(SecondRow)));
    await until(() => lastLabels === "a,b,c");
    await settle(client);
    const rendersBefore = { list: listRenders, row: rowRenders };
    queryCalls = 0;

    // A row in the list: the list renders once; the component reading row 2 does not.
    await client.execute("UPDATE items SET label = 'A' WHERE id = 1");
    await until(() => lastLabels === "A,b,c");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(1);
    expect(rowRenders - rendersBefore.row).toBe(0);
    expect(queryCalls).toBe(0);

    // An unrelated table commit: no render anywhere, and still nothing re-executed.
    await client.execute("INSERT INTO other VALUES (1, 'unrelated')");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(1);
    expect(rowRenders - rendersBefore.row).toBe(0);
    expect(queryCalls).toBe(0);

    // Row 2 itself: both render, once.
    await client.execute("UPDATE items SET label = 'B' WHERE id = 2");
    await until(() => lastLabels === "A,B,c");
    await settle(client);
    expect(listRenders - rendersBefore.list).toBe(2);
    expect(rowRenders - rendersBefore.row).toBe(1);
    expect(queryCalls).toBe(0);

    root.unmount();
    await list.close();
    await client.close();
  });
});
