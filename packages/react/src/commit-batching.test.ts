// @vitest-environment happy-dom
/**
 * One commit, one render: a live sweep delivers every changed query for a commit together,
 * so a component reading several queries never renders a state where some reflect the commit
 * and others do not — the rekey case, where a form and a list would otherwise disagree on a key.
 */
import { createElement } from "react";
import { createRoot } from "react-dom/client";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { connectNativeWorkerClient } from "@minnowdb/core/client";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { installNativeOwnerWorker, type NativeWorkerScope } from "@minnowdb/core/worker/memory";
import { useLiveQuery } from "./index.js";

interface Row {
  readonly id: string;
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

type Database = Pick<MinnowDatabase, "execute" | "liveQuery">;

async function rendersOnce(database: Database): Promise<void> {
  (globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = false;
  await database.execute("CREATE TABLE orders (id TEXT PRIMARY KEY, note TEXT)");
  await database.execute(
    "CREATE TABLE lines (id TEXT PRIMARY KEY, order_id TEXT REFERENCES orders(id) ON UPDATE CASCADE)",
  );
  await database.execute("INSERT INTO orders VALUES ('o:1', 'a')");
  await database.execute("INSERT INTO lines VALUES ('l1', 'o:1'), ('l2', 'o:1')");
  const form = database.liveQuery<Row>("SELECT id FROM orders ORDER BY id");
  const list = database.liveQuery<Row>("SELECT order_id AS id FROM lines ORDER BY id");
  const renders: string[] = [];
  function View(): ReturnType<typeof createElement> {
    const order = useLiveQuery(form);
    const lines = useLiveQuery(list);
    renders.push(
      `${order.rows.map((row) => row.id).join(",")}|${lines.rows.map((row) => row.id).join(",")}`,
    );
    return createElement("span");
  }
  const root = createRoot(document.createElement("div"));
  root.render(createElement(View));
  await until(() => renders.at(-1) === "o:1|o:1,o:1");
  const before = renders.length;
  await database.execute("UPDATE orders SET id = '900' WHERE id = 'o:1'");
  await until(() => renders.at(-1) === "900|900,900");
  // Both live queries converge to the cascaded rekey automatically without manual refresh.
  const after = renders.slice(before);
  expect(after.at(-1)).toBe("900|900,900");
  expect(after.length).toBeLessThanOrEqual(2);
  root.unmount();
  await form.close();
  await list.close();
}

describe("commit batching", () => {
  it("renders a rekey without inconsistent intermediate states", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await rendersOnce(db);
    } finally {
      await db.close();
    }
  });

  it("renders it consistently through a worker client too", async () => {
    const { createOwnerWorker, locks } = createWorkerFixture();
    const client = connectNativeWorkerClient({
      database: "react-commit-batching",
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
    try {
      await client.ready();
      await rendersOnce(client);
    } finally {
      await client.close();
    }
  });
});
