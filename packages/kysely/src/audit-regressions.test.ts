import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { MinnowDatabase, column, schema, table, type MinnowSqlDriver } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type { LiveDriver, LiveStore } from "@minnowdb/core/live";
import { Kysely, sql } from "kysely";
import {
  MinnowDialect,
  MinnowKyselyDriver,
  createKysely,
  createKyselyLiveQueries,
} from "./index.js";
import { decodeResultRows } from "./driver.js";

interface DB {
  items: { id: number; amount: string; payload: string };
}

describe("kysely P1 audit regressions", () => {
  it("removes individually closed live stores so live.refresh() succeeds", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({ dialect: new MinnowDialect({ driver: db }) });
    const live = createKyselyLiveQueries({ driver: db, db: kysely });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, amount NUMERIC, payload JSONB)");
      await db.execute("INSERT INTO items VALUES (1, '12.50', '{\"ok\":true}')");

      const s1 = live(kysely.selectFrom("items").selectAll());
      const s2 = live(kysely.selectFrom("items").select("id"));
      await s1.close();
      // Previously, live.refresh() called s1.refresh() and rejected with "Live store is closed".
      await expect(live.refresh()).resolves.toBeUndefined();
      await s2.close();
    } finally {
      await live.close();
      await kysely.destroy();
      await db.close();
    }
  });

  it("decodes duplicate column names with the last column's decoder without __proto__ pollution", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({
      dialect: new MinnowDialect({
        driver: db,
        resultDecoding: { numeric: "number", json: "parse" },
      }),
    });
    try {
      const res = await sql<{ x: string; __proto__: unknown }>`
        SELECT '12.50'::NUMERIC AS x, 'plain-text'::TEXT AS x, '{"polluted":true}'::JSONB AS "__proto__"
      `.execute(kysely);
      const row = res.rows[0] as Record<string, unknown>;
      // Second column `x` is TEXT, so it must NOT be passed through column 0's NUMERIC decoder.
      expect(row.x).toBe("plain-text");
      expect(Object.prototype.hasOwnProperty.call(row, "__proto__")).toBe(true);
      expect((Object.getPrototypeOf(row) as Record<string, unknown>).polluted).toBeUndefined();
    } finally {
      await kysely.destroy();
      await db.close();
    }
  });

  it("keeps newly created deduped live stores alive across initial macrotasks when idleTimeoutMs is 0 and rejects subscribe on closed entries before calling inner subscribe", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({ dialect: new MinnowDialect({ driver: db }) });
    const live = createKyselyLiveQueries({
      driver: db,
      db: kysely,
      dedupe: true,
      idleTimeoutMs: 0,
    });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, amount NUMERIC, payload JSONB)");
      await db.execute("INSERT INTO items VALUES (1, '12.50', '{\"ok\":true}')");

      const store = live(kysely.selectFrom("items").select("id").orderBy("id"));
      // Simulate React render -> async commit delay before useSyncExternalStore subscribes.
      await new Promise((resolve) => setTimeout(resolve, 25));

      const unsubscribe = store.subscribe(() => undefined);
      const deadline = Date.now() + 2_000;
      while (store.getSnapshot().status !== "ready" && Date.now() < deadline) {
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      expect(store.getSnapshot().status).toBe("ready");
      expect(store.getSnapshot().rows).toEqual([{ id: 1 }]);
      unsubscribe();

      // Re-acquiring right after unsubscribe with idleTimeoutMs: 0 also receives the 1 s handoff
      // grace window so a subsequent consumer can subscribe after async commit delay.
      const reacquired = live(kysely.selectFrom("items").select("id").orderBy("id"));
      expect(reacquired).toBe(store);
      await new Promise((resolve) => setTimeout(resolve, 15));
      const unsubscribe2 = reacquired.subscribe(() => undefined);
      expect(reacquired.getSnapshot().status).toBe("ready");
      expect(reacquired.getSnapshot().rows).toEqual([{ id: 1 }]);
      unsubscribe2();
    } finally {
      await live.close();
      await kysely.destroy();
      await db.close();
    }

    // Verify subscribing to a closed entry throws BEFORE touching originalSubscribe.
    const innerSubscribe = vi.fn(() => () => undefined);
    const mockStore = {
      getSnapshot: () => ({ status: "loading" as const, rows: [] }),
      subscribe: innerSubscribe,
      refresh: () => Promise.resolve(),
      close: () => Promise.resolve(),
    } as unknown as LiveStore<object>;
    const mockDriver: LiveDriver = {
      liveQuery: () => mockStore as never,
    };
    const mockLive = createKyselyLiveQueries({
      driver: mockDriver,
      dedupe: true,
      idleTimeoutMs: 0,
    });
    const fakeQuery = {
      compile: () => ({ sql: "SELECT 1", parameters: [], query: { kind: "SelectQueryNode" } }),
      execute: async () => [],
    };
    const wrapped = mockLive(fakeQuery as never);
    await wrapped.close();
    expect(() => wrapped.subscribe(() => undefined)).toThrow(/closed/i);
    expect(innerSubscribe).not.toHaveBeenCalled();
    await mockLive.close();
  });

  it("drains in-flight transactions before MinnowKyselyDriver.destroy() resolves", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<DB>({ dialect: new MinnowDialect({ driver: db }) });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, amount NUMERIC, payload JSONB)");

      let txStarted!: () => void;
      const started = new Promise<void>((resolve) => {
        txStarted = resolve;
      });
      let txCommitted = false;

      const txPromise = kysely.transaction().execute(async (trx) => {
        txStarted();
        await new Promise((resolve) => setTimeout(resolve, 40));
        await trx.insertInto("items").values({ id: 1, amount: "10.00", payload: "{}" }).execute();
        txCommitted = true;
      });

      await started;
      await kysely.destroy();
      expect(txCommitted).toBe(true);
      await txPromise;

      // Closing the underlying database right after destroy() must not have interrupted the tx.
      const rows = (await db.query("SELECT id FROM items")).rows();
      expect(rows).toEqual([{ id: 1 }]);
    } finally {
      await db.close();
    }
  });

  it("decodes SUM(BIGINT) to number under resultDecoding: { numeric: 'number' } and matches inferred TS types", async () => {
    const metricsSchema = schema([
      table("metrics", {
        id: column.integer().unique(),
        big: column.bigint(),
      }),
    ]);

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(metricsSchema);
    await db.insert("metrics", [
      { id: 1, big: 100n },
      { id: 2, big: 200n },
    ]);

    const rawDb = createKysely({ driver: db, schema: metricsSchema });
    const numDb = createKysely({
      driver: db,
      schema: metricsSchema,
      resultDecoding: { numeric: "number" },
    });
    try {
      const rawQuery = rawDb
        .selectFrom("metrics")
        .select((eb) => [eb.fn.sum("big").as("total"), eb.fn.avg("big").as("average")]);
      const rawRows = await rawQuery.execute();
      expectTypeOf(rawRows).toEqualTypeOf<
        Array<{ total: bigint | null; average: string | null }>
      >();
      // PostgreSQL's AVG over BIGINT is NUMERIC, at its division scale.
      expect(rawRows).toEqual([{ total: 300n, average: "150.0000000000000000" }]);

      const numQuery = numDb
        .selectFrom("metrics")
        .select((eb) => [eb.fn.sum("big").as("total"), eb.fn.avg("big").as("average")]);
      const numRows = await numQuery.execute();
      expectTypeOf(numRows).toEqualTypeOf<
        Array<{ total: number | null; average: number | null }>
      >();
      expect(numRows).toEqual([{ total: 300, average: 150 }]);
      expect(typeof numRows[0]?.total).toBe("number");

      // Huge bigint outside IEEE-754 finite range throws RangeError just like overflowed NUMERIC text.
      const overflowResult = {
        columns: [
          {
            name: "total",
            sqlType: "numeric",
            nullable: true,
            type: { kind: "decimal", precision: null, scale: 0 },
          },
        ],
        rowCount: 1,
        rows: () => [{ total: 10n ** 400n }],
        values: () => [10n ** 400n],
      } as unknown as Parameters<typeof decodeResultRows>[0];
      expect(() => decodeResultRows(overflowResult, { numeric: "number" })).toThrow(RangeError);
    } finally {
      await rawDb.destroy();
      await numDb.destroy();
      await db.close();
    }
  });

  it("introspector reads autoIncrement/defaultSql from describeCatalog and adapter keeps supportsMultipleConnections=true", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        "CREATE TABLE meta_t (id SERIAL PRIMARY KEY, status TEXT NOT NULL DEFAULT 'open')",
      );
      const dialect = new MinnowDialect({ driver: db });
      expect(dialect.createAdapter().supportsMultipleConnections).toBe(true);
      const tables = await dialect.createIntrospector().getTables();
      const meta = tables.find((t) => t.name === "meta_t");
      expect(meta).toBeDefined();
      const idCol = meta?.columns.find((c) => c.name === "id");
      const statusCol = meta?.columns.find((c) => c.name === "status");
      expect(idCol?.isAutoIncrementing).toBe(true);
      expect(statusCol?.hasDefaultValue).toBe(true);
    } finally {
      await db.close();
    }
  });

  it("a refused BEGIN on startTransaction() does not wedge later queries", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<Record<string, never>>({
      dialect: new MinnowDialect({ driver: db }),
    });
    try {
      await expect(
        kysely.startTransaction().setIsolationLevel("snapshot").execute(),
      ).rejects.toThrow();

      const outcome = await Promise.race([
        sql<{ x: number }>`SELECT 1 AS x`.execute(kysely).then((r) => r.rows),
        new Promise<"wedged">((resolve) => setTimeout(() => resolve("wedged"), 1500)),
      ]);
      expect(outcome).toEqual([{ x: 1 }]);
    } finally {
      await kysely.destroy();
      await db.close();
    }
  });

  it("supports controlled transactions with savepoint rollback", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const kysely = new Kysely<{ t: { id: number } }>({
      dialect: new MinnowDialect({ driver: db }),
    });
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY)");
      await kysely.insertInto("t").values({ id: 1 }).execute();
      const controlled = await kysely.startTransaction().execute();
      const point = await controlled.savepoint("point").execute();
      await point.insertInto("t").values({ id: 2 }).execute();
      await point.rollbackToSavepoint("point").execute();
      await controlled.commit().execute();
      expect(await kysely.selectFrom("t").selectAll().orderBy("id").execute()).toEqual([{ id: 1 }]);
    } finally {
      await kysely.destroy();
      await db.close();
    }
  });
});

describe("Kysely transaction lifecycle and connection release guards", () => {
  function gatedDriver(database: MinnowDatabase) {
    let entered!: () => void;
    let proceed!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const go = new Promise<void>((resolve) => {
      proceed = resolve;
    });
    const driver: MinnowSqlDriver = {
      query: database.query.bind(database),
      execute: database.execute.bind(database),
      cursor: database.cursor.bind(database),
      prepare: database.prepare.bind(database),
      describeCatalog: database.describeCatalog.bind(database),
      transaction: (body, options) =>
        database.transaction(async (tx) => {
          entered();
          await go;
          return body(tx);
        }, options),
    };
    return { driver, started, proceed };
  }

  const within = <T>(work: Promise<T>, ms = 1_500): Promise<T | "hung"> =>
    Promise.race([work, new Promise<"hung">((resolve) => setTimeout(() => resolve("hung"), ms))]);

  it("refuses a second BEGIN on a connection whose transaction is open, which stays usable", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute("CREATE TABLE lifecycle (id INT PRIMARY KEY)");
      const driver = new MinnowKyselyDriver(database);
      const compile = new Kysely<{ lifecycle: { id: number } }>({
        dialect: new MinnowDialect({ driver: database }),
      });
      const connection = await driver.acquireConnection();
      await driver.beginTransaction(connection, {});
      const second = await within(
        driver.beginTransaction(connection, {}).then(
          () => "began",
          (error: unknown) => String(error),
        ),
      );
      expect(second).toMatch(/already has an active transaction/);
      await connection.executeQuery(compile.insertInto("lifecycle").values({ id: 1 }).compile());
      expect(await within(driver.commitTransaction(connection))).toBeUndefined();
      await driver.releaseConnection(connection);
      expect((await database.query("SELECT id FROM lifecycle")).rows()).toEqual([{ id: 1 }]);
      const next = await within(driver.acquireConnection());
      expect(next).not.toBe("hung");
      if (next !== "hung") await driver.releaseConnection(next);
      await compile.destroy();
    } finally {
      await database.close();
    }
  });

  it("refuses BEGIN on a released connection", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const driver = new MinnowKyselyDriver(database);
      const connection = await driver.acquireConnection();
      await driver.releaseConnection(connection);
      await expect(driver.beginTransaction(connection, {})).rejects.toThrow(/released/);
      const next = await within(driver.acquireConnection());
      expect(next).not.toBe("hung");
      if (next !== "hung") await driver.releaseConnection(next);
    } finally {
      await database.close();
    }
  });

  it.each(["release", "rollback"] as const)(
    "rejects a BEGIN that a %s ended before it was ready, and never uses its transaction",
    async (ending) => {
      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await database.execute("CREATE TABLE lifecycle (id INT PRIMARY KEY)");
        const { driver: gated, started, proceed } = gatedDriver(database);
        const driver = new MinnowKyselyDriver(gated);
        const compile = new Kysely<{ lifecycle: { id: number } }>({
          dialect: new MinnowDialect({ driver: database }),
        });
        const connection = await driver.acquireConnection();
        const begin = driver.beginTransaction(connection, {}).then(
          () => "began",
          (error: unknown) => String(error),
        );
        await started;
        const ended =
          ending === "release"
            ? driver.releaseConnection(connection)
            : driver.rollbackTransaction(connection);
        proceed();
        expect(await within(begin)).toMatch(/ended before BEGIN/);
        expect(await within(ended)).toBeUndefined();
        await expect(
          connection.executeQuery(compile.insertInto("lifecycle").values({ id: 6 }).compile()),
        ).rejects.toThrow(/released/);
        await driver.releaseConnection(connection);
        const next = await within(driver.acquireConnection());
        expect(next).not.toBe("hung");
        if (next !== "hung") {
          await next.executeQuery(compile.insertInto("lifecycle").values({ id: 7 }).compile());
          await driver.releaseConnection(next);
        }
        expect((await database.query("SELECT id FROM lifecycle")).rows()).toEqual([{ id: 7 }]);
        await compile.destroy();
      } finally {
        await database.close();
      }
    },
  );

  it.each(["commit", "rollback"] as const)(
    "releaseConnection() waits for an in-flight %s before unlocking the next caller",
    async (action) => {
      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await database.execute("CREATE TABLE settle_race (id INT PRIMARY KEY)");
        let settlingStarted!: () => void;
        let allowSettle!: () => void;
        const enteredSettle = new Promise<void>((resolve) => {
          settlingStarted = resolve;
        });
        const proceedSettle = new Promise<void>((resolve) => {
          allowSettle = resolve;
        });
        const slowDriver: MinnowSqlDriver = {
          query: database.query.bind(database),
          execute: database.execute.bind(database),
          cursor: database.cursor.bind(database),
          prepare: database.prepare.bind(database),
          describeCatalog: database.describeCatalog.bind(database),
          transaction: (body, options) =>
            database.transaction(async (tx) => {
              try {
                return await body(tx);
              } finally {
                settlingStarted();
                await proceedSettle;
              }
            }, options),
        };
        const driver = new MinnowKyselyDriver(slowDriver);
        const compile = new Kysely<{ settle_race: { id: number } }>({
          dialect: new MinnowDialect({ driver: database }),
        });
        const conn = await driver.acquireConnection();
        await driver.beginTransaction(conn, {});
        await conn.executeQuery(compile.insertInto("settle_race").values({ id: 1 }).compile());

        const finishing =
          action === "commit" ? driver.commitTransaction(conn) : driver.rollbackTransaction(conn);
        await enteredSettle;

        let nextAcquired = false;
        const releasing = driver.releaseConnection(conn);
        const nextPromise = driver.acquireConnection().then((next) => {
          nextAcquired = true;
          return next;
        });

        await new Promise((resolve) => setTimeout(resolve, 25));
        expect(nextAcquired).toBe(false);

        allowSettle();
        await Promise.all([finishing, releasing]);
        const nextConn = await within(nextPromise);
        expect(nextAcquired).toBe(true);
        expect(nextConn).not.toBe("hung");
        if (nextConn !== "hung") await driver.releaseConnection(nextConn);
        expect((await database.query("SELECT id FROM settle_race")).rows()).toEqual(
          action === "commit" ? [{ id: 1 }] : [],
        );
        await compile.destroy();
      } finally {
        await database.close();
      }
    },
  );

  it("refuses a released connection and streams a raw SELECT through the cursor", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE nums (n INT PRIMARY KEY)");
      await db.execute("INSERT INTO nums SELECT i FROM generate_series(1, 25) g(i)");
      const calls = { execute: 0, cursor: 0 };
      const counting: MinnowSqlDriver = {
        query: db.query.bind(db),
        execute: (...args: Parameters<typeof db.execute>) => {
          calls.execute++;
          return db.execute(...args);
        },
        cursor: (...args: Parameters<typeof db.cursor>) => {
          calls.cursor++;
          return db.cursor(...args);
        },
        prepare: db.prepare.bind(db),
        describeCatalog: db.describeCatalog.bind(db),
        transaction: db.transaction.bind(db),
      };
      const driver = new MinnowKyselyDriver(counting);
      const kysely = new Kysely<object>({ dialect: new MinnowDialect({ driver: db }) });
      const connection = await driver.acquireConnection();
      let rows = 0;
      let chunks = 0;
      for await (const chunk of connection.streamQuery(
        sql`select n from nums order by n`.compile(kysely),
        10,
      )) {
        rows += chunk.rows.length;
        chunks++;
      }
      expect([rows, chunks > 1]).toEqual([25, true]);
      expect(calls).toEqual({ execute: 0, cursor: 1 });
      await driver.releaseConnection(connection);
      const query = sql`select 1 as one`.compile(kysely);
      await expect(connection.executeQuery(query)).rejects.toThrow(TypeError);
      await expect(connection.streamQuery(query, 10).next()).rejects.toThrow(/released/);
      await kysely.destroy();
    } finally {
      await db.close();
    }
  });
});
