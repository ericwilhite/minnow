import { MinnowDatabase, type MinnowSqlDriver } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type {
  AcquireOptions,
  OwnerLease,
  StorageBackend,
  StoreSession,
} from "@minnowdb/core/storage/contracts";
import { Kysely } from "kysely";
import { beforeEach, describe, expect, it } from "vitest";
import { MinnowDialect } from "./dialect.js";
import { decodedRows, MinnowKyselyDriver } from "./driver.js";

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

  it("decodes rows via decodedRows and validates driver transaction arguments", async () => {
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
    expect(decodedRows(raw, columns, {})).toBe(raw);
    expect(decodedRows(raw, columns, { numeric: "number", json: "parse" })).toEqual([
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
