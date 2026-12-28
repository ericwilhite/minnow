import { describe, expect, expectTypeOf, it, vi } from "vitest";
import { MinnowDatabase, column, schema, table } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import type { LiveDriver, LiveStore } from "@minnowdb/core/live";
import { Kysely, sql } from "kysely";
import { MinnowDialect, createKysely, createKyselyLiveQueries } from "./index.js";
import { decodeResultRows } from "./driver.js";

interface DB {
  items: { id: number; amount: string; payload: string };
}

describe("kysely live query, decoding, and lifecycle edge cases", () => {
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
      // Closing s1 removes it from the registry so live.refresh() does not call s1.refresh().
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

  it("decodes TIMESTAMP and TIMESTAMPTZ to Date under resultDecoding: { timestamp: 'Date' }", async () => {
    const eventsSchema = schema([
      table("events", {
        id: column.integer().unique(),
        at: column.timestamptz(),
        plain: column.timestamp().nullable(),
        day: column.date(),
      }),
    ]);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(eventsSchema);
    const resultDecoding = { timestamp: "Date" } as const;
    const kysely = createKysely({ driver: db, schema: eventsSchema, resultDecoding });
    try {
      const at = new Date("2026-12-27T10:20:30.456Z");
      await kysely
        .insertInto("events")
        .values([
          { id: 1, at, plain: at, day: "2026-12-27" },
          // Before 1970 and before the year 0, where milliseconds round down, too.
          { id: 2, at: new Date(-1), plain: null, day: "1969-12-31" },
          { id: 3, at: new Date(-62_198_755_200_001), plain: null, day: "1969-12-31" },
        ])
        .execute();
      const rows = await kysely
        .selectFrom("events")
        .select((eb) => ["at", "plain", "day", eb.cast("plain", "timestamp").as("cast")])
        .where("at", "<=", at)
        .orderBy("id")
        .execute();
      expectTypeOf(rows).toEqualTypeOf<
        Array<{ at: Date; plain: Date | null; day: string; cast: Date | null }>
      >();
      // A TIMESTAMP has no zone: read as UTC, whatever the zone of the page.
      expect(rows).toEqual([
        { at, plain: at, day: "2026-12-27", cast: at },
        { at: new Date(-1), plain: null, day: "1969-12-31", cast: null },
        { at: new Date(-62_198_755_200_001), plain: null, day: "1969-12-31", cast: null },
      ]);
      const text = createKysely({ driver: db, schema: eventsSchema }).selectFrom("events");
      const plain = await text.select("at").where("id", "=", 1).execute();
      expectTypeOf(plain).toEqualTypeOf<Array<{ at: string }>>();
      expect(plain).toEqual([{ at: "2026-12-27T10:20:30.456000Z" }]);
      // Years outside 0000 to 9999, and microseconds, which a Date does not have.
      await db.execute("UPDATE events SET plain = '2026-12-27 10:20:30.456999' WHERE id = 1");
      await db.execute("UPDATE events SET plain = '12345-01-02 03:04:05' WHERE id = 2");
      const far = await kysely.selectFrom("events").select("plain").orderBy("id").execute();
      expect(far).toEqual([
        { plain: at },
        { plain: new Date("+012345-01-02T03:04:05Z") },
        { plain: null },
      ]);
      await db.execute("UPDATE events SET at = 'infinity' WHERE id = 1");
      await expect(kysely.selectFrom("events").select("at").execute()).rejects.toThrow(RangeError);
    } finally {
      await kysely.destroy();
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

  it("introspector reads autoIncrement, identity and defaultSql from describeCatalog", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute(
        `CREATE TABLE meta_t (
           id SERIAL PRIMARY KEY,
           always_id INT GENERATED ALWAYS AS IDENTITY,
           default_id INT GENERATED BY DEFAULT AS IDENTITY,
           status TEXT NOT NULL DEFAULT 'open',
           note TEXT
         )`,
      );
      const dialect = new MinnowDialect({ driver: db });
      expect(dialect.createAdapter().supportsMultipleConnections).toBe(true);
      const tables = await dialect.createIntrospector().getTables();
      const meta = tables.find((t) => t.name === "meta_t");
      // Kysely's own PostgreSQL introspector calls a column with a sequence behind it (SERIAL and
      // both kinds of IDENTITY) auto-incrementing.
      expect(meta?.columns.map((c) => [c.name, c.isAutoIncrementing, c.hasDefaultValue])).toEqual([
        ["id", true, true],
        ["always_id", true, true],
        ["default_id", true, true],
        ["status", false, true],
        ["note", false, false],
      ]);
    } finally {
      await db.close();
    }
  });
});
