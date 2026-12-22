import { Kysely, sql } from "kysely";
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { NativeKyselyDriver, NativeMinnowDialect, type NativeSqlDriver } from "./index.js";

describe("kysely/next P1 audit regressions", () => {
  it("introspector reads autoIncrement/defaultSql from describeCatalog and adapter keeps supportsMultipleConnections=true", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        "CREATE TABLE meta_t (id SERIAL PRIMARY KEY, status TEXT NOT NULL DEFAULT 'open')",
      );
      const dialect = new NativeMinnowDialect({ driver: db });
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
      dialect: new NativeMinnowDialect({ driver: db }),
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
});

describe("native Kysely transaction lifecycle (TLA-ts driver counterexamples)", () => {
  /** A driver whose transaction body waits at `proceed` after BEGIN, before the caller's body. */
  function gatedDriver(database: MinnowDatabase) {
    let entered!: () => void;
    let proceed!: () => void;
    const started = new Promise<void>((resolve) => {
      entered = resolve;
    });
    const go = new Promise<void>((resolve) => {
      proceed = resolve;
    });
    const driver: NativeSqlDriver = {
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

  /** Settles within `ms`, or reports that it hung. */
  const within = <T>(work: Promise<T>, ms = 1_500): Promise<T | "hung"> =>
    Promise.race([work, new Promise<"hung">((resolve) => setTimeout(() => resolve("hung"), ms))]);

  it("refuses a second BEGIN on a connection whose transaction is open, which stays usable", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute("CREATE TABLE lifecycle (id INT PRIMARY KEY)");
      const driver = new NativeKyselyDriver(database);
      const compile = new Kysely<{ lifecycle: { id: number } }>({
        dialect: new NativeMinnowDialect({ driver: database }),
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
      // The first transaction was neither orphaned nor released: it commits its own work.
      await connection.executeQuery(compile.insertInto("lifecycle").values({ id: 1 }).compile());
      expect(await within(driver.commitTransaction(connection))).toBeUndefined();
      await driver.releaseConnection(connection);
      expect((await database.query("SELECT id FROM lifecycle")).rows()).toEqual([{ id: 1 }]);
      // The FIFO gate moved on: the next connection is handed out.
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
      const driver = new NativeKyselyDriver(database);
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
        const driver = new NativeKyselyDriver(gated);
        const compile = new Kysely<{ lifecycle: { id: number } }>({
          dialect: new NativeMinnowDialect({ driver: database }),
        });
        const connection = await driver.acquireConnection();
        const begin = driver.beginTransaction(connection, {}).then(
          () => "began",
          (error: unknown) => String(error),
        );
        await started; // BEGIN ran; the transaction is not ready yet
        const ended =
          ending === "release"
            ? driver.releaseConnection(connection)
            : driver.rollbackTransaction(connection);
        proceed();
        expect(await within(begin)).toMatch(/ended before BEGIN/);
        expect(await within(ended)).toBeUndefined();
        // The failed BEGIN released the connection: it refuses any further statement.
        await expect(
          connection.executeQuery(compile.insertInto("lifecycle").values({ id: 6 }).compile()),
        ).rejects.toThrow(/released/);
        await driver.releaseConnection(connection);
        // Nothing runs inside the rolled-back transaction: the next connection is handed out,
        // and its write goes to the database itself.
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
        const slowDriver: NativeSqlDriver = {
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
        const driver = new NativeKyselyDriver(slowDriver);
        const compile = new Kysely<{ settle_race: { id: number } }>({
          dialect: new NativeMinnowDialect({ driver: database }),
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
});

describe("native Kysely connection use after release and raw-SQL streaming", () => {
  it("refuses a released connection and streams a raw SELECT through the cursor", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE nums (n INT PRIMARY KEY)");
      await db.execute("INSERT INTO nums SELECT i FROM generate_series(1, 25) g(i)");
      const calls = { execute: 0, cursor: 0 };
      const counting: NativeSqlDriver = {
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
      const driver = new NativeKyselyDriver(counting);
      const kysely = new Kysely<object>({ dialect: new NativeMinnowDialect({ driver: db }) });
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
