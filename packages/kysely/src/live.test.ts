import fc from "fast-check";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { MinnowDatabase, column, schema, table, type Result } from "@minnowdb/core";
import { connectWorkerClient } from "@minnowdb/core/client";
import { installOwnerWorker, type OwnerWorkerScope } from "@minnowdb/core/worker/memory";
import { CamelCasePlugin, Kysely, sql, type KyselyPlugin, type OrderByNode } from "kysely";
import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { seedsFor } from "../../core/dist/testing/seeds.js";
import { createReach, NATIVE_KYSELY_LIVE_REACH } from "../../core/dist/testing/reach.js";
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
    const scope: OwnerWorkerScope = {
      onmessage: null,
      postMessage: (data) => queueMicrotask(() => listener?.({ data })),
    };
    const service = installOwnerWorker(scope, () => new MemoryBackend(), {}, { locks });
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
    const client = connectWorkerClient({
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

  it("validates idleTimeoutMs and preserves non-deduped defaults", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    try {
      for (const bad of [-1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY, 1.5]) {
        expect(() => createKyselyLiveQueries({ driver: database, idleTimeoutMs: bad })).toThrow(
          RangeError,
        );
      }

      const defaultLive = createKyselyLiveQueries({ driver: database });
      const q = db.selectFrom("orders").select(["id", "status"]).orderBy("id");
      const a = defaultLive(q);
      const b = defaultLive(q);
      expect(a).not.toBe(b);
      await defaultLive.close();

      const explicitFalse = createKyselyLiveQueries({
        driver: database,
        dedupe: false,
        idleTimeoutMs: 50,
      });
      const c = explicitFalse(q);
      const d = explicitFalse(q);
      expect(c).not.toBe(d);
      await explicitFalse.close();
    } finally {
      await db.destroy();
      await database.close();
    }
  });

  it("deduplicates identical queries with stable identity and separates modes and typed params", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    const spy = vi.spyOn(database, "liveQuery");
    const live = createKyselyLiveQueries({ driver: database, dedupe: true });

    try {
      const q = db.selectFrom("orders").select(["id", "status", "total"]).orderBy("id");
      const s1 = live(q);
      const s2 = live(q);
      expect(s1).toBe(s2);
      expect(spy).toHaveBeenCalledTimes(1);

      // Mode and option separation
      const c1 = live.changes(q, { key: "id" });
      const c2 = live.changes(q, { key: "id" });
      const cOtherKey = live.changes(q, { key: "status" });
      const cWithTable = live.changes(q, { key: "id", table: "orders" });
      const w1 = live.window(q, { key: "id", limit: 2 });
      const w2 = live.window(q, { key: "id", limit: 2 });
      const wLimit3 = live.window(q, { key: "id", limit: 3 });
      const wOffset0 = live.window(q, { key: "id", limit: 2, offset: 0 });
      const wOffset1 = live.window(q, { key: "id", limit: 2, offset: 1 });
      const wTable = live.window(q, { key: "id", limit: 2, table: "orders" });

      expect(c1).toBe(c2);
      expect(w1).toBe(w2);
      const distinctModeStores = new Set<object>([
        s1,
        c1,
        cOtherKey,
        cWithTable,
        w1,
        wLimit3,
        wOffset0,
        wOffset1,
        wTable,
      ]);
      expect(distinctModeStores.size).toBe(9);

      // Lossless parameter key encoding: never collide across JS types or values
      const withParam = (value: unknown) =>
        db
          .selectFrom("orders")
          .select("id")
          .where(sql<boolean>`${sql.val(value)} IS NOT DISTINCT FROM ${sql.val(value)}`);

      const pNum1 = live(withParam(1));
      const pNum1Again = live(withParam(1));
      const pStr1 = live(withParam("1"));
      const pBig1 = live(withParam(1n));
      const pZero = live(withParam(0));
      const pNegZero = live(withParam(-0));
      const pBoolTrue = live(withParam(true));
      const pStrTrue = live(withParam("true"));
      const pNull = live(withParam(null));
      const pStrNull = live(withParam("null"));
      const pDate1 = live(withParam(new Date(1000)));
      const pDate1Again = live(withParam(new Date(1000)));
      const pDate2 = live(withParam(new Date(2000)));
      const pNum1000 = live(withParam(1000));
      const pBytes1 = live(withParam(new Uint8Array([1, 2])));
      const pBytes1Again = live(withParam(new Uint8Array([1, 2])));
      const pBytes2 = live(withParam(new Uint8Array([1, 3])));
      const pArrNum = live(withParam([1, 2]));
      const pArrNumAgain = live(withParam([1, 2]));
      const pArrStr = live(withParam(["1", "2"]));

      expect(pNum1).toBe(pNum1Again);
      expect(pDate1).toBe(pDate1Again);
      expect(pBytes1).toBe(pBytes1Again);
      expect(pArrNum).toBe(pArrNumAgain);

      const distinctParamStores = new Set<object>([
        pNum1,
        pStr1,
        pBig1,
        pZero,
        pNegZero,
        pBoolTrue,
        pStrTrue,
        pNull,
        pStrNull,
        pDate1,
        pDate2,
        pNum1000,
        pBytes1,
        pBytes2,
        pArrNum,
        pArrStr,
      ]);
      expect(distinctParamStores.size).toBe(16);
    } finally {
      spy.mockRestore();
      await live.close();
      await db.destroy();
      await database.close();
    }
  });

  it("evicts never-subscribed stores after the initial mount grace window (React Suspense discard)", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    vi.useFakeTimers();
    const live = createKyselyLiveQueries({ driver: database, dedupe: true, idleTimeoutMs: 40 });

    try {
      const q = db.selectFrom("orders").select("id").orderBy("id");
      const first = live(q);
      // Never subscribed or closed — survives past idleTimeoutMs so React can commit/subscribe.
      await vi.advanceTimersByTimeAsync(90);
      expect(live(q)).toBe(first);

      // Once the 1 s handoff grace window elapses with no subscriber, it is evicted & closed.
      await vi.advanceTimersByTimeAsync(1_050);
      expect(() => first.subscribe(() => undefined)).toThrow(/closed/i);

      const second = live(q);
      expect(second).not.toBe(first);
    } finally {
      vi.useRealTimers();
      await live.close();
      await db.destroy();
      await database.close();
    }
  });

  it("refcounts subscribers, keeps subscriptions warm across the idle window, and evicts after idleTimeoutMs", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    await db.insertInto("orders").values({ id: 1, status: "pending", total: 10 }).execute();

    const live = createKyselyLiveQueries({ driver: database, dedupe: true, idleTimeoutMs: 60 });
    try {
      const q = db.selectFrom("orders").select(["id", "status"]).orderBy("id");
      const store = live(q);
      const unsub1 = store.subscribe(() => undefined);
      const unsub2 = store.subscribe(() => undefined);
      await until(() => expect(store.getSnapshot().status).toBe("ready"));
      expect(store.getSnapshot().rows).toEqual([{ id: 1, status: "pending" }]);

      // Releasing one subscriber (even twice) must not trigger idle eviction while another remains.
      unsub1();
      unsub1();
      await new Promise((resolve) => setTimeout(resolve, 90));
      expect(live(q)).toBe(store);
      expect(store.getSnapshot().status).toBe("ready");

      // Releasing the last subscriber starts the idle timer while keeping the store warm.
      unsub2();
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(live(q)).toBe(store);
      expect(store.getSnapshot().status).toBe("ready");

      // Re-subscribing within idleTimeoutMs cancels teardown without flashing back to loading.
      const unsub3 = store.subscribe(() => undefined);
      expect(store.getSnapshot().status).toBe("ready");
      await new Promise((resolve) => setTimeout(resolve, 90));
      expect(live(q)).toBe(store);
      expect(store.getSnapshot().status).toBe("ready");

      // After the last subscriber unsubscribes and idleTimeoutMs elapses, the store is evicted & closed.
      unsub3();
      await new Promise((resolve) => setTimeout(resolve, 110));
      expect(() => store.subscribe(() => undefined)).toThrow(/closed/i);
      const fresh = live(q);
      expect(fresh).not.toBe(store);
    } finally {
      await live.close();
      await db.destroy();
      await database.close();
    }
  });

  it("closes on next macrotask after last unsubscribe when idleTimeoutMs is 0 (StrictMode safe) and supports explicit store.close()", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    // Setting idleTimeoutMs alone implies dedupe: true.
    const live = createKyselyLiveQueries({ driver: database, idleTimeoutMs: 0 });

    try {
      const q1 = db.selectFrom("orders").select("id").orderBy("id");
      const s1 = live(q1);
      expect(live(q1)).toBe(s1);
      const unsub = s1.subscribe(() => undefined);
      await until(() => expect(s1.getSnapshot().status).toBe("ready"));

      // React StrictMode synchronous unsubscribe -> re-subscribe must survive at idleTimeoutMs: 0.
      unsub();
      const resub = s1.subscribe(() => undefined);
      await new Promise((resolve) => setTimeout(resolve, 10));
      expect(live(q1)).toBe(s1);

      resub();
      await new Promise((resolve) => setTimeout(resolve, 10));
      expect(() => s1.subscribe(() => undefined)).toThrow(/closed/i);
      const s2 = live(q1);
      expect(s2).not.toBe(s1);

      // Explicit store.close() evicts from cache and keeps live.refresh() healthy for other stores.
      const q2 = db.selectFrom("other").select("id").orderBy("id");
      const other = live(q2);
      const unsubOther = other.subscribe(() => undefined);
      await until(() => expect(other.getSnapshot().status).toBe("ready"));

      await s2.close();
      expect(live(q1)).not.toBe(s2);
      await expect(live.refresh()).resolves.toBeUndefined();
      unsubOther();
    } finally {
      await live.close();
      await db.destroy();
      await database.close();
    }
  });

  it("clears all pending idle timers when live.close() is called", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    vi.useFakeTimers();
    const IDLE_MS = 31_337;
    // Track the idle timers by their delay rather than counting every fake timer: the in-process
    // owner answers in microtasks, so its own live-query timers (the alive heartbeat, the refresh
    // tick) can start during close() and belong to the database, not to `live`. The delay is one
    // no other timer uses (LiveStore#settle waits 30 000 ms).
    const setTimeoutSpy = vi.spyOn(globalThis, "setTimeout");
    const clearTimeoutSpy = vi.spyOn(globalThis, "clearTimeout");
    const pendingIdleTimers = (): unknown[] => {
      const cleared = new Set(clearTimeoutSpy.mock.calls.map(([id]) => id));
      return setTimeoutSpy.mock.calls.flatMap((call, index) => {
        const id: unknown = setTimeoutSpy.mock.results[index]?.value;
        return call[1] === IDLE_MS && !cleared.has(id as never) ? [id] : [];
      });
    };
    try {
      const live = createKyselyLiveQueries({
        driver: database,
        dedupe: true,
        idleTimeoutMs: IDLE_MS,
      });

      const q1 = db.selectFrom("orders").select("id").orderBy("id");
      const q2 = db.selectFrom("other").select("id").orderBy("id");
      live(q1);
      const s2 = live(q2);
      const unsub2 = s2.subscribe(() => undefined);
      unsub2();

      expect(pendingIdleTimers()).toHaveLength(2);
      await live.close();
      expect(pendingIdleTimers()).toEqual([]);
    } finally {
      setTimeoutSpy.mockRestore();
      clearTimeoutSpy.mockRestore();
      vi.useRealTimers();
      await db.destroy();
      await database.close();
    }
  });

  it("does not trap React Suspense cold loads in an idle-eviction loop (idle=0, 1, slow load)", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(shopSchema);
    const db = createKysely({ driver: database, schema: shopSchema });
    await db.insertInto("orders").values({ id: 1, status: "pending", total: 10 }).execute();

    try {
      for (const idleTimeoutMs of [0, 1, 30_000]) {
        const live = createKyselyLiveQueries({
          driver: database,
          db,
          dedupe: true,
          idleTimeoutMs,
        });
        try {
          const q = db.selectFrom("orders").select(["id", "status"]).orderBy("id");
          let renders = 0;
          let settled = false;
          let unsubscribe: (() => void) | null = null;
          while (renders < 20) {
            renders += 1;
            const store = live(q);
            if (store.getSnapshot().status === "loading") {
              await store.refresh();
              // React schedules the post-Suspense retry render on a later macrotask.
              await new Promise((resolve) => setTimeout(resolve, 5));
              continue;
            }
            unsubscribe = store.subscribe(() => undefined);
            expect(store.getSnapshot().rows).toEqual([{ id: 1, status: "pending" }]);
            settled = true;
            break;
          }
          expect(settled, `idleTimeoutMs=${String(idleTimeoutMs)}`).toBe(true);
          expect(renders, `idleTimeoutMs=${String(idleTimeoutMs)}`).toBe(2);
          unsubscribe?.();
        } finally {
          await live.close();
        }
      }

      // Initial load slower than idleTimeoutMs (60ms decode vs 15ms idleTimeoutMs).
      const slowDb = db.withPlugin({
        transformQuery: ({ node }) => node,
        transformResult: async ({ result }) => {
          await new Promise((resolve) => setTimeout(resolve, 60));
          return result;
        },
      });
      const slowLive = createKyselyLiveQueries({
        driver: database,
        db: slowDb,
        dedupe: true,
        idleTimeoutMs: 15,
      });
      try {
        const q = slowDb.selectFrom("orders").select(["id", "status"]).orderBy("id");
        let renders = 0;
        let settled = false;
        let unsubscribe: (() => void) | null = null;
        while (renders < 10) {
          renders += 1;
          const store = slowLive(q);
          if (store.getSnapshot().status === "loading") {
            await store.refresh();
            await new Promise((resolve) => setTimeout(resolve, 5));
            continue;
          }
          unsubscribe = store.subscribe(() => undefined);
          expect(store.getSnapshot().rows).toEqual([{ id: 1, status: "pending" }]);
          settled = true;
          break;
        }
        expect(settled).toBe(true);
        expect(renders).toBe(2);
        unsubscribe?.();

        // A discarded Suspense load that never subscribes still evicts after the 1s reveal grace window.
        const qDiscarded = slowDb.selectFrom("other").select("id").orderBy("id");
        const discarded = slowLive(qDiscarded);
        await discarded.refresh();
        await new Promise((resolve) => setTimeout(resolve, 1150));
        expect(() => discarded.subscribe(() => undefined)).toThrow(/closed/i);

        // Window limit and offset validation reject non-positive / negative values.
        expect(() => slowLive.window(q, { key: "id", limit: 0 })).toThrow(
          "Live query window limit must be a positive whole number",
        );
        expect(() => slowLive.window(q, { key: "id", limit: 5, offset: -1 })).toThrow(
          "Live query window offset must be a non-negative whole number",
        );
      } finally {
        await slowLive.close();
      }
    } finally {
      await db.destroy();
      await database.close();
    }
  });
});

interface SeededPersonDB {
  personRecord: { id: number; firstName: string; amount: number };
}

for (const seed of seedsFor("next-native-kysely-live", [8894, 8895]))
  it(`delivers native Kysely plugins and keyed windows seed=${String(seed)}`, async () => {
    const reach = createReach("native Kysely live", NATIVE_KYSELY_LIVE_REACH);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 1, max: 50 }), async (n) => {
        reach.beginHistory();
        const native = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 64 << 20,
        });
        const db = new Kysely<SeededPersonDB>({
          dialect: new MinnowDialect({
            driver: native,
            resultDecoding: { numeric: "number" },
          }),
          plugins: [new CamelCasePlugin()],
        });
        const live = createKyselyLiveQueries({ driver: native, db });
        try {
          await native.execute(
            "CREATE TABLE person_record(id INT PRIMARY KEY,first_name TEXT,amount NUMERIC)",
          );
          await native.execute(
            "INSERT INTO person_record VALUES(1,'before',12.3400),(2,'later',22.0000)",
          );
          const query = db.selectFrom("personRecord").selectAll().orderBy("id");
          const store = live.window(query, { key: "id", table: "person_record", limit: 1 });
          expectTypeOf(store.$inferKey).toEqualTypeOf<number>();
          const stop = store.subscribe(() => undefined);
          try {
            await store.refresh();
            expect(store.getSnapshot().rows).toEqual([
              { id: 1, firstName: "before", amount: 12.34 },
            ]);
            const first = store.getSnapshot();
            if (first.status !== "ready") throw new Error("Expected initial live result");
            expectTypeOf(first.result).toEqualTypeOf<Result | undefined>();
            expect(first.result?.rows()).toEqual([
              { id: 1, first_name: "before", amount: "12.3400" },
            ]);
            reach.reach("plugin SQL");
            reach.reach("plugin result");
            reach.reach("native decoding");
            reach.reach("window");
            await native.execute("UPDATE person_record SET first_name=$1 WHERE id=1", [String(n)]);
            const end = Date.now() + 10000;
            while (store.getSnapshot().rows[0]?.firstName !== String(n)) {
              const snapshot = store.getSnapshot();
              if (snapshot.status === "error") throw snapshot.error;
              if (Date.now() > end) throw new Error("Native Kysely update did not arrive");
              await new Promise((resolve) => setTimeout(resolve, 2));
            }
            const updated = store.getSnapshot();
            if (updated.status !== "ready") throw new Error("Expected a ready keyed update");
            expect(updated.changes).toEqual(
              expect.arrayContaining([expect.objectContaining({ type: "update" })]),
            );
            reach.reach("keyed update");
            await live.refresh();
            reach.reach("refresh");
            expect(() =>
              live.window(db.selectFrom("personRecord").selectAll(), { key: "id", limit: 1 }),
            ).toThrow(/ORDER BY/);
            expect(() => live.window(query, { key: "id", limit: 0 })).toThrow(/limit/);
          } finally {
            stop();
            await store.close();
          }
          await live.close();
          expect(() => live(query)).toThrow(/closed/);
          expect((await native.query("SELECT 1 n")).rows()).toEqual([{ n: 1 }]);
          reach.reach("factory disposal");
        } finally {
          await live.close();
          await db.destroy();
          await native.close();
        }
      }),
      { seed, numRuns: 4 },
    );
    reach.assertReached();
  }, 120000);
