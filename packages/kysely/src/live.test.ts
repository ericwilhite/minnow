import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { MinnowDatabase, column, schema, table } from "@minnowdb/core";
import { connectNativeWorkerClient } from "@minnowdb/core/client";
import { installNativeOwnerWorker, type NativeWorkerScope } from "@minnowdb/core/worker/memory";
import { CamelCasePlugin, Kysely, type KyselyPlugin, type OrderByNode } from "kysely";
import { describe, expect, expectTypeOf, it } from "vitest";
import { MinnowDialect } from "./dialect.js";
import { createKysely } from "./create-kysely.js";
import { createKyselyLiveQueries } from "./live.js";

async function until(assertion: () => void): Promise<void> {
  let failure: unknown;
  for (let attempt = 0; attempt < 150; attempt += 1) {
    try {
      assertion();
      return;
    } catch (error) {
      failure = error;
      await new Promise<void>((resolve) => setTimeout(resolve, 5));
    }
  }
  throw failure;
}

function createWorkerPair(): {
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
    const worker = {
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
    };
    return worker as unknown as Worker;
  };
  return { createOwnerWorker, locks };
}

/** Adds or removes the final top-level ORDER BY without changing the rest of the Kysely query. */
function transformOrderBy(orderBy: OrderByNode | undefined): KyselyPlugin {
  return {
    transformQuery: ({ node }) => {
      if (node.kind !== "SelectQueryNode") return node;
      if (orderBy !== undefined) return Object.freeze({ ...node, orderBy });
      const { orderBy: _orderBy, ...unordered } = node;
      void _orderBy;
      return Object.freeze(unordered);
    },
    transformResult: async ({ result }) => result,
  };
}

const shopSchema = schema([
  table("orders", {
    id: column.integer().unique(),
    status: column.enum(["pending", "complete"]),
    total: column.numeric({ precision: 12, scale: 2 }),
  }),
  table("other", { id: column.integer().unique() }),
]);

describe("Kysely live queries", () => {
  it("infers rows through both the wrapper and Kysely $call", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    const live = createKyselyLiveQueries({ driver: database });
    const builder = db
      .selectFrom("orders")
      .select(["id", "status", "total"])
      .where("status", "=", "pending")
      .orderBy("id");
    const wrapped = live(builder);
    const piped = builder.$call(live);
    expectTypeOf<typeof wrapped.$inferRow>().toEqualTypeOf<{
      id: number;
      status: "pending" | "complete";
      total: string;
    }>();
    expectTypeOf(piped).toEqualTypeOf(wrapped);

    let notifications = 0;
    const unsubscribe = wrapped.subscribe(() => {
      notifications += 1;
    });
    await until(() => expect(wrapped.getSnapshot().status).toBe("ready"));
    expect(wrapped.getSnapshot().rows).toEqual([]);

    await db.insertInto("orders").values({ id: 1, status: "pending", total: 12.5 }).execute();
    await live.refresh();
    await until(() =>
      expect(wrapped.getSnapshot().rows).toEqual([{ id: 1, status: "pending", total: "12.50" }]),
    );

    const ready = wrapped.getSnapshot();
    await db.insertInto("other").values({ id: 1 }).execute();
    await new Promise((resolve) => setTimeout(resolve, 20));
    expect(wrapped.getSnapshot().rows).toEqual(ready.rows);
    expect(notifications).toBeGreaterThanOrEqual(2);

    unsubscribe();
    await wrapped.close();
    await piped.close();
    await live.close();
    await db.destroy();
    await database.close();
  });

  it("keeps an array parameter bound under = ANY across live refreshes", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    const live = createKyselyLiveQueries({ driver: database });
    const watched = live(
      db
        .selectFrom("orders")
        .select("id")
        .where((eb) => eb("id", "=", eb.fn.any(eb.val([2, 3]))))
        .orderBy("id"),
    );
    const unsubscribe = watched.subscribe(() => undefined);
    await until(() => expect(watched.getSnapshot().status).toBe("ready"));
    expect(watched.getSnapshot().rows).toEqual([]);
    await db
      .insertInto("orders")
      .values([
        { id: 1, status: "pending", total: 1 },
        { id: 3, status: "pending", total: 3 },
      ])
      .execute();
    await live.refresh();
    await until(() => expect(watched.getSnapshot().rows).toEqual([{ id: 3 }]));
    unsubscribe();
    await watched.close();
    await live.close();
    await db.destroy();
    await database.close();
  });

  it("executes through Kysely plugins when given the db", async () => {
    const runtimeSchema = schema([
      table("person_record", {
        id: column.integer().unique(),
        first_name: column.string(),
      }),
    ]);
    interface CamelDatabase {
      personRecord: { id: number; firstName: string };
    }
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(runtimeSchema);
    const db = new Kysely<CamelDatabase>({
      dialect: new MinnowDialect({ driver: database, schema: runtimeSchema }),
    }).withPlugin(new CamelCasePlugin());
    const live = createKyselyLiveQueries({ driver: database, db });
    const people = live(db.selectFrom("personRecord").select(["id", "firstName"]).orderBy("id"));
    expectTypeOf<typeof people.$inferRow>().toEqualTypeOf<{
      id: number;
      firstName: string;
    }>();
    const unsubscribe = people.subscribe(() => undefined);
    await until(() => expect(people.getSnapshot().status).toBe("ready"));

    await db.insertInto("personRecord").values({ id: 1, firstName: "Ada" }).execute();
    await live.refresh();
    await until(() => expect(people.getSnapshot().rows).toEqual([{ id: 1, firstName: "Ada" }]));

    unsubscribe();
    await live.close();
    await db.destroy();
    await database.close();
  });

  it("produces typed keyed changes and bounded ordered windows", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    const live = createKyselyLiveQueries({ driver: database });
    await db
      .insertInto("orders")
      .values([
        { id: 1, status: "pending", total: 1 },
        { id: 2, status: "pending", total: 2 },
        { id: 3, status: "pending", total: 3 },
      ])
      .execute();

    const builder = db.selectFrom("orders").select(["id", "status", "total"]).orderBy("id");
    const changes = live.changes(builder, { key: "id" });
    const windowed = live.window(builder, { key: "id", limit: 2 });
    expectTypeOf<typeof changes.$inferKey>().toEqualTypeOf<number>();
    expectTypeOf<typeof windowed.$inferRow>().toEqualTypeOf<{
      id: number;
      status: "pending" | "complete";
      total: string;
    }>();
    const unsubscribeChanges = changes.subscribe(() => undefined);
    const unsubscribeWindow = windowed.subscribe(() => undefined);
    await until(() => expect(changes.getSnapshot().status).toBe("ready"));
    await until(() => expect(windowed.getSnapshot().status).toBe("ready"));
    expect(windowed.getSnapshot().rows.map(({ id }) => id)).toEqual([1, 2]);

    await db.updateTable("orders").set({ total: 10 }).where("id", "=", 1).execute();
    await until(() => {
      const snapshot = changes.getSnapshot();
      expect(
        snapshot.status === "ready" && snapshot.changes.some(({ type }) => type === "update"),
      ).toBe(true);
    });
    const changed = changes.getSnapshot();
    if (changed.status !== "ready") throw new Error("Expected changes to be ready");
    expect(changed.changes).toEqual([
      {
        type: "update",
        row: { id: 1, status: "pending", total: "10.00" },
        previous: { id: 1, status: "pending", total: "1.00" },
        index: 0,
      },
    ]);

    await db.insertInto("orders").values({ id: 0, status: "pending", total: 0 }).execute();
    await live.refresh();
    await until(() => expect(windowed.getSnapshot().rows[0]?.id).toBe(0));
    expect(windowed.getSnapshot().rows.map(({ id }) => id)).toEqual([0, 1]);

    expect(() =>
      live.window(db.selectFrom("orders").select(["id", "status"]), {
        key: "id",
        limit: 2,
      }),
    ).toThrow(/ORDER BY/);

    unsubscribeChanges();
    unsubscribeWindow();
    await changes.close();
    await windowed.close();
    await live.close();
    await db.destroy();
    await database.close();
  });

  it("validates window ordering after Kysely plugins transform the final query", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    const live = createKyselyLiveQueries({ driver: database });
    await db
      .insertInto("orders")
      .values([
        { id: 3, status: "pending", total: 3 },
        { id: 1, status: "pending", total: 1 },
        { id: 2, status: "pending", total: 2 },
      ])
      .execute();

    const orderBy = db.selectFrom("orders").select("id").orderBy("id").toOperationNode().orderBy;
    if (orderBy === undefined) throw new Error("Expected the Kysely query to carry ORDER BY");
    const pluginOrdered = db
      .selectFrom("orders")
      .select(["id", "status"])
      .withPlugin(transformOrderBy(orderBy));
    const windowed = live.window(pluginOrdered, { key: "id", limit: 2 });
    const unsubscribe = windowed.subscribe(() => undefined);
    await until(() => expect(windowed.getSnapshot().status).toBe("ready"));
    expect(windowed.getSnapshot().rows.map(({ id }) => id)).toEqual([1, 2]);

    const pluginUnordered = db
      .selectFrom("orders")
      .select(["id", "status"])
      .orderBy("id")
      .withPlugin(transformOrderBy(undefined));
    expect(() => live.window(pluginUnordered, { key: "id", limit: 2 })).toThrow(/ORDER BY/);

    unsubscribe();
    await windowed.close();
    await live.close();
    await db.destroy();
    await database.close();
  });

  it("decodes engine-delivered results through the dialect and plugins across the worker boundary", async () => {
    const { createOwnerWorker, locks } = createWorkerPair();
    const client = connectNativeWorkerClient({
      database: "kysely-live-worker",
      locks,
      createOwnerWorker,
      openBroker: null,
      context: () => ({
        kind: "page",
        visible: true,
        platform: { mobile: false },
        superseded: false,
      }),
      platform: { mobile: false },
      announcements: false,
    });
    await client.ready();
    await client.migrate(shopSchema);
    await client.execute(`CREATE TABLE people (id INTEGER PRIMARY KEY, first_name TEXT NOT NULL)`);
    const db = createKysely({
      driver: client,
      schema: shopSchema,
      resultDecoding: { numeric: "number" },
    }).withPlugin(new CamelCasePlugin());
    const live = createKyselyLiveQueries({ driver: client, db });
    let selects = 0;
    const execute = client.execute.bind(client);
    client.execute = ((sqlText: string, ...rest: unknown[]) => {
      if (/^\s*select/i.test(sqlText)) selects += 1;
      return (execute as (...args: unknown[]) => unknown)(sqlText, ...rest);
    }) as typeof client.execute;
    const orders = live(db.selectFrom("orders").select(["id", "status", "total"]));
    const people = live(
      (db as unknown as Kysely<{ people: { id: number; firstName: string } }>)
        .selectFrom("people")
        .selectAll(),
    );
    const unsubscribe = orders.subscribe(() => undefined);
    const unsubscribePeople = people.subscribe(() => undefined);
    await until(() => expect(orders.getSnapshot().status).toBe("ready"));
    await until(() => expect(people.getSnapshot().status).toBe("ready"));
    await db.insertInto("orders").values({ id: 1, status: "pending", total: 3 }).execute();
    await client.insert("people", [{ id: 1, first_name: "Ada" }]);
    await live.refresh();
    await until(() =>
      expect(orders.getSnapshot().rows).toEqual([{ id: 1, status: "pending", total: 3 }]),
    );
    await until(() => expect(people.getSnapshot().rows).toEqual([{ id: 1, firstName: "Ada" }]));
    expect(selects).toBe(0);
    unsubscribePeople();
    unsubscribe();
    await live.close();
    await db.destroy();
    await client.close();
  });

  it("refuses a db that is not on the Minnow dialect", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      expect(() =>
        createKyselyLiveQueries({
          driver: database,
          db: { getExecutor: () => ({ adapter: {}, plugins: [] }) as never },
        }),
      ).toThrow(/Minnow dialect/);
    } finally {
      await database.close();
    }
  });
});
