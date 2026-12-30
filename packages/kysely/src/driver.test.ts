import { MinnowDatabase, type MinnowSqlDriver } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type {
  AcquireOptions,
  OwnerLease,
  StorageBackend,
  StoreSession,
} from "@minnowdb/core/storage/contracts";
import { Kysely, sql } from "kysely";
import { beforeEach, describe, expect, it } from "vitest";
import { MinnowDialect } from "./dialect.js";
import { decodeResultRows, isStreamableRawSql, MinnowKyselyDriver } from "./driver.js";

interface PersonTable {
  id: number;
  name: string;
}

interface TestDatabase {
  person: PersonTable;
  person_source: PersonTable;
}

describe("MinnowKyselyDriver", () => {
  let database: MinnowDatabase;
  let db: Kysely<TestDatabase>;

  beforeEach(async () => {
    database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    db = new Kysely<TestDatabase>({ dialect: new MinnowDialect({ driver: database }) });
    for (const name of ["person", "person_source"] as const) {
      await db.schema
        .createTable(name)
        .addColumn("id", "integer", (column) => column.primaryKey())
        .addColumn("name", "text", (column) => column.notNull())
        .execute();
    }
  });

  describe("connection mutex", () => {
    it("keeps a concurrent db-level query out of an open transaction", async () => {
      await db.insertInto("person").values({ id: 1, name: "before" }).execute();

      const order: string[] = [];
      let concurrentRead: Promise<Array<{ id: number; name: string }>> | undefined;
      let concurrentWrite: Promise<unknown> | undefined;
      await expect(
        db.transaction().execute(async (trx) => {
          await trx.insertInto("person").values({ id: 2, name: "inside" }).execute();
          // Issued while the transaction holds the connection, deliberately not awaited here:
          // awaiting them inside the callback would deadlock, exactly as with Kysely's other
          // single-connection dialects.
          concurrentRead = db
            .selectFrom("person")
            .selectAll()
            .orderBy("id")
            .execute()
            .then((rows) => {
              order.push("concurrent-read");
              return rows;
            });
          concurrentWrite = db
            .insertInto("person")
            .values({ id: 3, name: "concurrent" })
            .execute()
            .then(() => order.push("concurrent-write"));
          // Give the concurrent statements every chance to run inside the open transaction.
          await new Promise((resolve) => setTimeout(resolve, 25));
          order.push("transaction-end");
          throw new Error("force rollback");
        }),
      ).rejects.toThrow("force rollback");

      if (concurrentRead === undefined || concurrentWrite === undefined) {
        throw new Error("the transaction callback never issued the concurrent statements");
      }
      const rows = await concurrentRead;
      await concurrentWrite;
      // The concurrent statements waited for ROLLBACK instead of joining the transaction.
      expect(order).toEqual(["transaction-end", "concurrent-read", "concurrent-write"]);
      // The read never observed the uncommitted row.
      expect(rows.map((row) => row.name)).not.toContain("inside");
      // The concurrent write was not rolled back with the transaction.
      expect(await db.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
        { id: 1 },
        { id: 3 },
      ]);
    });

    it("serializes two concurrent transactions instead of interleaving BEGIN", async () => {
      // Without serialization the second BEGIN would join or reject against the first open
      // transaction; with it, both commit.
      const first = db.transaction().execute(async (trx) => {
        await trx.insertInto("person").values({ id: 1, name: "first" }).execute();
        await new Promise((resolve) => setTimeout(resolve, 20));
        return "first";
      });
      const second = db.transaction().execute(async (trx) => {
        await trx.insertInto("person").values({ id: 2, name: "second" }).execute();
        return "second";
      });
      expect(await Promise.all([first, second])).toEqual(["first", "second"]);
      expect(await db.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
        { id: 1 },
        { id: 2 },
      ]);
    });

    it("releases the connection after a fully consumed stream", async () => {
      await db
        .insertInto("person")
        .values([
          { id: 1, name: "a" },
          { id: 2, name: "b" },
          { id: 3, name: "c" },
        ])
        .execute();
      const streamed: number[] = [];
      for await (const row of db.selectFrom("person").select("id").orderBy("id").stream(2)) {
        streamed.push(row.id);
      }
      expect(streamed).toEqual([1, 2, 3]);
      expect(await db.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
        { id: 1 },
        { id: 2 },
        { id: 3 },
      ]);
    });

    it("releases the connection when a stream is abandoned before it finishes", async () => {
      await db
        .insertInto("person")
        .values([
          { id: 1, name: "a" },
          { id: 2, name: "b" },
          { id: 3, name: "c" },
        ])
        .execute();
      for await (const row of db.selectFrom("person").select("id").orderBy("id").stream(1)) {
        expect(row.id).toBe(1);
        break;
      }
      // A held connection would deadlock this query.
      expect(await db.selectFrom("person").select("id").orderBy("id").executeTakeFirst()).toEqual({
        id: 1,
      });
    });

    it("releases the connection when a stream is aborted mid-flight", async () => {
      await db
        .insertInto("person")
        .values([
          { id: 1, name: "a" },
          { id: 2, name: "b" },
          { id: 3, name: "c" },
        ])
        .execute();
      const controller = new AbortController();
      await expect(
        (async () => {
          for await (const row of db
            .selectFrom("person")
            .select("id")
            .orderBy("id")
            .stream({ chunkSize: 1, signal: controller.signal })) {
            expect(row.id).toBe(1);
            controller.abort(new Error("stop streaming"));
          }
        })(),
      ).rejects.toThrow("stop streaming");
      // A held connection would deadlock this query.
      expect(await db.selectFrom("person").select("id").orderBy("id").executeTakeFirst()).toEqual({
        id: 1,
      });
    });
  });

  describe("savepoints", () => {
    it("creates, rolls back to, and releases nested savepoints", async () => {
      const trx = await db.startTransaction().execute();
      try {
        await trx.insertInto("person").values({ id: 1, name: "one" }).execute();
        const afterOne = await trx.savepoint("after_one").execute();
        await afterOne.insertInto("person").values({ id: 2, name: "two" }).execute();
        const afterTwo = await afterOne.savepoint("after_two").execute();
        await afterTwo.insertInto("person").values({ id: 3, name: "three" }).execute();
        expect(await afterTwo.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
          { id: 1 },
          { id: 2 },
          { id: 3 },
        ]);

        // Rolling back to the inner savepoint removes row 3 while the transaction stays open.
        const rolledBack = await afterTwo.rollbackToSavepoint("after_two").execute();
        expect(await rolledBack.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
          { id: 1 },
          { id: 2 },
        ]);

        // Rolling back to the outer savepoint removes row 2 as well.
        const outer = await rolledBack.rollbackToSavepoint("after_one").execute();
        expect(await outer.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
          { id: 1 },
        ]);

        await outer.insertInto("person").values({ id: 4, name: "four" }).execute();
        await outer.releaseSavepoint("after_one").execute();
        await trx.commit().execute();
      } catch (error) {
        await trx.rollback().execute();
        throw error;
      }
      expect(await db.selectFrom("person").select("id").orderBy("id").execute()).toEqual([
        { id: 1 },
        { id: 4 },
      ]);
    });

    it("discards work after a released savepoint when the transaction rolls back", async () => {
      await db.insertInto("person").values({ id: 1, name: "committed" }).execute();
      const trx = await db.startTransaction().execute();
      await trx.insertInto("person").values({ id: 2, name: "staged" }).execute();
      const savepoint = await trx.savepoint("staged").execute();
      await savepoint.insertInto("person").values({ id: 3, name: "nested" }).execute();
      await savepoint.releaseSavepoint("staged").execute();
      await trx.rollback().execute();
      expect(await db.selectFrom("person").select("id").execute()).toEqual([{ id: 1 }]);
    });
  });

  describe("transaction failure recovery", () => {
    it("recovers after a controlled transaction's settings are refused", async () => {
      await expect(
        db.startTransaction().setIsolationLevel("serializable").execute(),
      ).rejects.toThrow(/isolation level|not supported/i);
      await db.insertInto("person").values({ id: 41, name: "after" }).execute();
      expect(await db.selectFrom("person").select("id").where("id", "=", 41).execute()).toEqual([
        { id: 41 },
      ]);
    });

    it("recovers after BEGIN itself is refused", async () => {
      let failNext = true;
      const flakyDriver: MinnowSqlDriver = {
        query: database.query.bind(database),
        execute: database.execute.bind(database),
        cursor: database.cursor.bind(database),
        prepare: database.prepare.bind(database),
        describeCatalog: database.describeCatalog.bind(database),
        transaction: (body, options) => {
          if (failNext) {
            failNext = false;
            return Promise.reject(new TypeError("BEGIN refused"));
          }
          return database.transaction(body, options);
        },
      };
      const flakyDb = new Kysely<TestDatabase>({
        dialect: new MinnowDialect({ driver: flakyDriver }),
      });
      await expect(flakyDb.startTransaction().execute()).rejects.toThrow("BEGIN refused");
      await flakyDb.insertInto("person").values({ id: 42, name: "after" }).execute();
      expect(
        await flakyDb.selectFrom("person").select("id").where("id", "=", 42).execute(),
      ).toEqual([{ id: 42 }]);
      await flakyDb.destroy();
    });

    it("treats rolling back an already-closed transaction as success", async () => {
      const driver = new MinnowKyselyDriver(database);
      const connection = await driver.acquireConnection();
      try {
        await driver.beginTransaction(connection, {});
        await connection.executeQuery(
          db.insertInto("person").values({ id: 43, name: "inside" }).compile(),
        );
        await driver.commitTransaction(connection);
        await expect(driver.rollbackTransaction(connection)).resolves.toBeUndefined();
      } finally {
        await driver.releaseConnection(connection);
      }
      expect(await db.selectFrom("person").select("id").where("id", "=", 43).execute()).toEqual([
        { id: 43 },
      ]);
    });
  });

  describe("MERGE", () => {
    const merge = (kysely: Kysely<TestDatabase>) =>
      kysely
        .mergeInto("person")
        .using("person_source", "person_source.id", "person.id")
        .whenMatched()
        .thenUpdateSet((eb) => ({ name: eb.ref("person_source.name") }))
        .whenNotMatched()
        .thenInsertValues((eb) => ({
          id: eb.ref("person_source.id"),
          name: eb.ref("person_source.name"),
        }));

    it("rejects RETURNING on MERGE loudly instead of returning no rows", async () => {
      const withReturning = merge(db).returning("person.id");
      expect(() => withReturning.compile()).toThrow(
        "Minnow does not support RETURNING on MERGE statements",
      );
      await expect(withReturning.execute()).rejects.toThrow(
        "Minnow does not support RETURNING on MERGE statements",
      );
      const withReturningAll = merge(db).returningAll("person");
      expect(() => withReturningAll.compile()).toThrow(
        "Minnow does not support RETURNING on MERGE statements",
      );
    });

    it("still executes MERGE without RETURNING and reports affected rows", async () => {
      await db.insertInto("person").values({ id: 1, name: "old" }).execute();
      await db
        .insertInto("person_source")
        .values([
          { id: 1, name: "updated" },
          { id: 2, name: "inserted" },
        ])
        .execute();
      const result = await merge(db).executeTakeFirstOrThrow();
      expect(result.numChangedRows).toBe(2n);
      expect(await db.selectFrom("person").selectAll().orderBy("id").execute()).toEqual([
        { id: 1, name: "updated" },
        { id: 2, name: "inserted" },
      ]);
    });
  });
});

describe("buffered query cancellation", () => {
  class AbortingBackend implements StorageBackend {
    readonly #inner = new MemoryBackend();
    readonly fence = this.#inner.fence;
    reads = 0;
    abortAtRead = Number.POSITIVE_INFINITY;
    readonly controller = new AbortController();

    acquire(options?: AcquireOptions): Promise<OwnerLease> {
      return this.#inner.acquire(options);
    }

    async open(lease: OwnerLease): Promise<StoreSession> {
      const session = await this.#inner.open(lease);
      const recordRead = async (count: number): Promise<void> => {
        this.reads += count;
        if (this.reads >= this.abortAtRead) {
          this.controller.abort(new Error("stop buffered query"));
          await new Promise((resolve) => setTimeout(resolve, 10));
        }
      };
      const origReadData = session.readData.bind(session);
      const origReadDataInto = session.readDataInto.bind(session);
      return new Proxy(session, {
        get(target, prop, receiver): unknown {
          if (prop === "readData") {
            return async (ranges: Parameters<StoreSession["readData"]>[0]) => {
              await recordRead(ranges.length);
              return origReadData(ranges);
            };
          }
          if (prop === "readDataInto") {
            return async (
              offset: number,
              buf: Uint8Array,
              options?: Parameters<StoreSession["readDataInto"]>[2],
            ) => {
              await recordRead(1);
              return origReadDataInto(offset, buf, options);
            };
          }
          const value: unknown = Reflect.get(target, prop, receiver);
          return typeof value === "function"
            ? (value as (...args: unknown[]) => unknown).bind(target)
            : value;
        },
      });
    }

    scratch() {
      return this.#inner.scratch();
    }
  }

  interface EventsDatabase {
    events: { id: number; label: string };
  }

  async function populatedStore(): Promise<AbortingBackend> {
    const store = new AbortingBackend();
    const writer = await MinnowDatabase.open({ backend: store, memoryLimitBytes: 32 << 20 });
    await writer.execute(`CREATE TABLE events (id INTEGER PRIMARY KEY, label TEXT NOT NULL)`);
    const pad = "x".repeat(2_000);
    for (let batch = 0; batch < 4; batch += 1) {
      const start = batch * 2_000;
      await writer.insert("events", {
        columns: {
          id: Array.from({ length: 2_000 }, (_, index) => start + index),
          label: Array.from({ length: 2_000 }, (_, index) => `${pad}-${String(start + index)}`),
        },
      });
    }
    await writer.close();
    return store;
  }

  it("forwards the AbortSignal to a buffered execute and the engine stops work", async () => {
    const store = await populatedStore();

    // A cold database over the same store measures what a complete buffered scan reads.
    store.reads = 0;
    const complete = await MinnowDatabase.open({ backend: store });
    const completeDb = new Kysely<EventsDatabase>({
      dialect: new MinnowDialect({ driver: complete }),
    });
    expect(await completeDb.selectFrom("events").selectAll().execute()).toHaveLength(8_000);
    const fullReads = store.reads;
    await completeDb.destroy();
    await complete.close();

    const database = await MinnowDatabase.open({ backend: store });
    store.reads = 0;
    store.abortAtRead = 1;
    let enginePromise: ReturnType<MinnowDatabase["execute"]> | undefined;
    const spyingDriver: MinnowSqlDriver = {
      query: database.query.bind(database),
      cursor: database.cursor.bind(database),
      prepare: database.prepare.bind(database),
      transaction: database.transaction.bind(database),
      describeCatalog: database.describeCatalog.bind(database),
      execute: ((sqlText, params, options) => {
        const pending = database.execute(sqlText, params, options);
        enginePromise = pending;
        return pending;
      }) as MinnowSqlDriver["execute"],
    };
    const db = new Kysely<EventsDatabase>({
      dialect: new MinnowDialect({ driver: spyingDriver }),
    });
    await expect(
      db.selectFrom("events").selectAll().execute({ signal: store.controller.signal }),
    ).rejects.toThrow("stop buffered query");
    if (enginePromise === undefined) throw new Error("the driver never received the query");
    await expect(enginePromise).rejects.toThrow("stop buffered query");
    const readsAtRejection = store.reads;
    expect(readsAtRejection).toBeGreaterThanOrEqual(0);
    expect(readsAtRejection).toBeLessThanOrEqual(fullReads);
    await new Promise((resolve) => setTimeout(resolve, 10));
    expect(store.reads).toBe(readsAtRejection);

    // The database remains usable after the cancelled statement.
    store.abortAtRead = Number.POSITIVE_INFINITY;
    expect(
      await db.selectFrom("events").select("id").where("id", "=", 7).executeTakeFirstOrThrow(),
    ).toEqual({ id: 7 });
    await db.destroy();
    await database.close();
  });

  it("rejects an already-aborted buffered execute without touching storage", async () => {
    const store = await populatedStore();
    const database = await MinnowDatabase.open({ backend: store });
    const db = new Kysely<EventsDatabase>({ dialect: new MinnowDialect({ driver: database }) });
    const controller = new AbortController();
    const reason = new Error("aborted before execution");
    controller.abort(reason);
    store.reads = 0;
    await expect(
      db.selectFrom("events").selectAll().execute({ signal: controller.signal }),
    ).rejects.toThrow("aborted before execution");
    expect(store.reads).toBe(0);
    await db.destroy();
    await database.close();
  });

  it("decodes rows via decodeResultRows and validates driver transaction arguments", async () => {
    const raw = [{ id: 1, total: "12.50", meta: '{"ok":true}', untouched: "x" }];
    const columns = [
      { name: "id", type: { kind: "int32", bits: 32 }, sqlType: "INT", nullable: false },
      {
        name: "total",
        type: { kind: "decimal", precision: 10, scale: 2 },
        sqlType: "NUMERIC(10,2)",
        nullable: false,
      },
      { name: "meta", type: { kind: "json", binary: true }, sqlType: "JSONB", nullable: false },
      { name: "untouched", type: { kind: "text" }, sqlType: "TEXT", nullable: false },
    ] as const;
    const fakeResult = {
      columns,
      rowCount: raw.length,
      rows: () => raw,
      values: (c: number) => {
        const col = columns[c];
        return col === undefined ? [] : raw.map((row) => row[col.name]);
      },
    } as unknown as Parameters<typeof decodeResultRows>[0];
    expect(decodeResultRows(fakeResult, {})).toBe(raw);
    expect(decodeResultRows(fakeResult, { numeric: "number", json: "parse" })).toEqual([
      { id: 1, total: 12.5, meta: { ok: true }, untouched: "x" },
    ]);

    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const driver = new MinnowKyselyDriver(database);
      const foreign = {} as Parameters<typeof driver.beginTransaction>[0];
      await expect(driver.beginTransaction(foreign, {})).rejects.toThrow(
        "Foreign Minnow Kysely connection",
      );
      const connection = await driver.acquireConnection();
      await expect(
        driver.beginTransaction(connection, { isolationLevel: "bogus" as never }),
      ).rejects.toThrow("Unsupported isolation level");
      const connection2 = await driver.acquireConnection();
      await expect(
        driver.beginTransaction(connection2, { accessMode: "invalid" as never }),
      ).rejects.toThrow("Unsupported access mode");
    } finally {
      await database.close();
    }
  });
});

describe("Kysely transaction lifecycle (TLA-ts driver counterexamples)", () => {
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

  /** Settles within `ms`, or reports that it hung. */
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

  it("hands the connection on when a COMMIT fails while releaseConnection() waits for it", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      let allow!: () => void;
      const proceed = new Promise<void>((resolve) => {
        allow = resolve;
      });
      const failing: MinnowSqlDriver = {
        query: database.query.bind(database),
        execute: database.execute.bind(database),
        cursor: database.cursor.bind(database),
        prepare: database.prepare.bind(database),
        describeCatalog: database.describeCatalog.bind(database),
        transaction: async (body, options) => {
          await database.transaction(body, options);
          await proceed;
          throw new Error("commit failed");
        },
      };
      const driver = new MinnowKyselyDriver(failing);
      const connection = await driver.acquireConnection();
      await driver.beginTransaction(connection, {});
      const committing = driver.commitTransaction(connection).then(
        () => "committed",
        (error: unknown) => String(error),
      );
      const releasing = driver.releaseConnection(connection);
      allow();
      // The failure is the committer's alone: the release and the next caller go on.
      expect(await within(committing)).toBe("Error: commit failed");
      expect(await within(releasing)).toBeUndefined();
      const next = await within(driver.acquireConnection());
      expect(next).not.toBe("hung");
      if (next !== "hung") await driver.releaseConnection(next);
      expect(await within(driver.destroy())).toBeUndefined();
    } finally {
      await database.close();
    }
  });
});

describe("connection use after release and raw-SQL streaming", () => {
  /** A driver that counts how statements reach the database. */
  function countingDriver(database: MinnowDatabase) {
    const calls = { execute: 0, cursor: 0 };
    const driver: MinnowSqlDriver = {
      query: database.query.bind(database),
      execute: (...args: Parameters<MinnowDatabase["execute"]>) => {
        calls.execute++;
        return database.execute(...args);
      },
      cursor: (...args: Parameters<MinnowDatabase["cursor"]>) => {
        calls.cursor++;
        return database.cursor(...args);
      },
      prepare: database.prepare.bind(database),
      describeCatalog: database.describeCatalog.bind(database),
      transaction: database.transaction.bind(database),
    };
    return { driver, calls };
  }

  it("refuses executeQuery and streamQuery on a released connection with TypeError", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      const driver = new MinnowKyselyDriver(database);
      const connection = await driver.acquireConnection();
      await driver.releaseConnection(connection);
      const query = sql`select 1 as one`.compile(
        new Kysely<object>({ dialect: new MinnowDialect({ driver: database }) }),
      );
      await expect(connection.executeQuery(query)).rejects.toThrow(TypeError);
      await expect(connection.executeQuery(query)).rejects.toThrow(/released/);
      const stream = connection.streamQuery(query, 10);
      await expect(stream.next()).rejects.toThrow(/released/);
    } finally {
      await database.close();
    }
  });

  it("streams a read-only raw SELECT through the cursor and buffers anything that may write", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute("CREATE TABLE nums (n INT PRIMARY KEY)");
      await database.execute("CREATE SEQUENCE seq");
      await database.execute("INSERT INTO nums SELECT i FROM generate_series(1, 25) g(i)");
      const { driver: counting, calls } = countingDriver(database);
      const driver = new MinnowKyselyDriver(counting);
      const kysely = new Kysely<object>({ dialect: new MinnowDialect({ driver: database }) });
      const connection = await driver.acquireConnection();
      const drain = async (text: ReturnType<typeof sql>) => {
        const chunks: number[] = [];
        for await (const chunk of connection.streamQuery(text.compile(kysely), 10))
          chunks.push(chunk.rows.length);
        return chunks;
      };
      // A plain read: frames from the cursor, never one buffered result.
      const sum = (chunks: number[]) => chunks.reduce((a, b) => a + b, 0);
      const plain = await drain(sql`/* lead */ (select n from nums order by n)`);
      expect(sum(plain)).toBe(25);
      expect(plain.length).toBeGreaterThan(1);
      expect(calls).toEqual({ execute: 0, cursor: 1 });
      const cte = await drain(sql`with t as (select n from nums) select n from t`);
      expect(sum(cte)).toBe(25);
      expect(cte.length).toBeGreaterThan(1);
      expect(calls).toEqual({ execute: 0, cursor: 2 });
      // A sequence call, or anything naming a writing word, is buffered through execute.
      expect(await drain(sql`select nextval('seq') as v`)).toEqual([1]);
      expect(await drain(sql`select n from nums order by n for update`)).toEqual([10, 10, 5]);
      expect(calls).toEqual({ execute: 2, cursor: 2 });
      await driver.releaseConnection(connection);
      await kysely.destroy();
    } finally {
      await database.close();
    }
  });

  it("classifies raw SQL conservatively", () => {
    for (const text of [
      "select 1",
      "  SELECT * FROM t",
      "-- note\nselect 1",
      "/* a */ /* b */ values (1)",
      "((select 1))",
      "with t as (select 1) select * from t",
      "table t",
    ])
      expect(isStreamableRawSql(text), text).toBe(true);
    for (const text of [
      "insert into t values (1)",
      "update t set a = 1",
      "with d as (delete from t returning *) select * from d",
      "select * from t for update",
      "select nextval('s')",
      "select * into copy from t",
      "begin",
      "-- unterminated comment",
      "/* unterminated",
      "explain select 1",
    ])
      expect(isStreamableRawSql(text), text).toBe(false);
  });
});
