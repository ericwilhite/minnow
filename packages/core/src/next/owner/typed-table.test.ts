/**
 * `typedTable()` against a real 1.0 `MinnowDatabase`: every handle operation is checked against
 * what plain SQL reads back, so the handle cannot drift from the engine it renders SQL for.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only cross-realm Date/Uint8Array fixtures.
import vm from "node:vm";
import fc from "fast-check";
import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { column, schema, table, type AnyColumn, type AnyTable } from "../../engine/schema.js";
import { MinnowError } from "../../minnow-error.js";
import { seedsFor } from "../../testing/seeds.js";
import { UniqueViolationError } from "../access/modify.js";
import { floatParameter } from "../exec/parameters.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "./database.js";
import { typedTable, type TypedTableFilter, type TypedTableKey } from "./typed-table.js";

const people = table("people", {
  id: column.integer().unique(),
  name: column.string(),
  nickname: column.string().nullable(),
  score: column.bigint().default(0n),
  joined: column.datetime().nullable(),
  active: column.boolean().default(true),
});

const entries = table(
  "entries",
  {
    tenant: column.uuid(),
    entry_no: column.integer(),
    memo: column.string(),
  },
  { primaryKey: ["tenant", "entry_no"] },
);

const notes = table("notes", { body: column.string() });

const TENANT = "9b2c7c8f-6f56-4a78-a8e1-7936cc12bd83";

/** `rows[index]`, failing the test when the read returned fewer rows. */
function nth<T>(rows: readonly T[], index: number): T {
  const row = rows[index];
  if (row === undefined) throw new Error(`expected a row at ${String(index)}`);
  return row;
}

describe("typedTable on a 1.0 MinnowDatabase", () => {
  let db: MinnowDatabase;

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(schema([people, entries, notes]));
  });

  afterEach(async () => {
    await db.close();
  });

  const sqlRows = async (sql: string) => (await db.query(sql)).rows();

  it("inserts with defaults and reads rows back with get() and all()", async () => {
    const handle = typedTable(db, people);
    const joined = new Date("2026-03-04T05:06:07.890Z");
    const inserted = await handle.insert([
      { id: 2, name: "Grace", score: 12n, joined },
      { id: 1, name: "Ada", nickname: "Countess" },
    ]);
    expect(inserted.affectedRows).toBe(2);

    const ada = await handle.get(1);
    expectTypeOf(ada).toEqualTypeOf<
      | {
          id: number;
          name: string;
          nickname: string | null;
          score: bigint;
          joined: Date | null;
          active: boolean;
        }
      | undefined
    >();
    expect(ada).toEqual({
      id: 1,
      name: "Ada",
      nickname: "Countess",
      score: 0n,
      joined: null,
      active: true,
    });
    const grace = await handle.get(2);
    expect(grace?.joined).toBeInstanceOf(Date);
    expect(grace?.joined?.getTime()).toBe(joined.getTime());
    expect(await handle.get(3)).toBeUndefined();

    // Key order by default, and the same rows SQL reads.
    const all = await handle.all();
    expect(all.map(({ id }) => id)).toEqual([1, 2]);
    expect(all.map(({ name, score }) => ({ name, score }))).toEqual(
      await sqlRows("SELECT name, score FROM people ORDER BY id"),
    );
  });

  it("filters, orders and limits with all()", async () => {
    const handle = typedTable(db, people);
    await handle.insert([
      { id: 1, name: "Ada", active: false },
      { id: 2, name: "Grace" },
      { id: 3, name: "Katherine", nickname: "Kat" },
      { id: 4, name: "Dorothy" },
    ]);
    expect((await handle.all({ where: { active: true } })).map(({ id }) => id)).toEqual([2, 3, 4]);
    expect((await handle.all({ where: { nickname: null } })).map(({ id }) => id)).toEqual([
      1, 2, 4,
    ]);
    expect(
      (await handle.all({ where: { active: true, nickname: null } })).map(({ id }) => id),
    ).toEqual([2, 4]);
    // An undefined filter value is ignored, as an omitted one.
    expect(await handle.all({ where: { name: undefined } })).toHaveLength(4);
    expect(
      (await handle.all({ orderBy: [["name", "desc"]], limit: 2 })).map(({ name }) => name),
    ).toEqual(["Katherine", "Grace"]);
    expect((await handle.all({ orderBy: ["name"] })).map(({ name }) => name)).toEqual([
      "Ada",
      "Dorothy",
      "Grace",
      "Katherine",
    ]);
    expect(await handle.all({ limit: 0 })).toEqual([]);
    await expect(handle.all({ limit: -1 })).rejects.toThrow(RangeError);
  });

  it("refuses a duplicate key on insert, skips it with ignoreConflicts, replaces it on upsert", async () => {
    const handle = typedTable(db, people);
    await handle.insert([{ id: 1, name: "Ada", nickname: "Countess", score: 5n }]);

    const duplicate = await handle
      .insert([{ id: 1, name: "Again" }])
      .catch((error: unknown) => error);
    expect(duplicate).toBeInstanceOf(UniqueViolationError);
    expect(duplicate).toBeInstanceOf(MinnowError);
    expect(duplicate).toMatchObject({ sqlState: "23505" });

    const ignored = await handle.insert(
      [
        { id: 1, name: "Ignored" },
        { id: 2, name: "Grace" },
      ],
      { ignoreConflicts: true },
    );
    expect(ignored.affectedRows).toBe(1);
    expect((await handle.get(1))?.name).toBe("Ada");

    // Upsert replaces the row: omitted columns take their default (or NULL), as on insert.
    await handle.upsert([
      { id: 1, name: "Ada Lovelace" },
      { id: 3, name: "Katherine", score: 9n },
    ]);
    expect(await handle.all()).toEqual(await sqlRows("SELECT * FROM people ORDER BY id"));
    expect(await handle.get(1)).toMatchObject({
      name: "Ada Lovelace",
      nickname: null,
      score: 0n,
    });
    expect(await handle.get(3)).toMatchObject({ name: "Katherine", score: 9n });
  });

  it("renders ON CONFLICT DO UPDATE for upsert and DO NOTHING for ignoreConflicts", async () => {
    const handle = typedTable(db, people);
    const execute = vi.spyOn(db, "execute");
    await handle.upsert([{ id: 1, name: "Ada" }]);
    await handle.insert([{ id: 1, name: "Ada" }], { ignoreConflicts: true });
    const [upsertSql, ignoreSql] = execute.mock.calls.map(([sql]) => sql);
    expect(upsertSql).toMatch(/ ON CONFLICT \("id"\) DO UPDATE SET "name" = EXCLUDED\."name", /);
    expect(upsertSql).not.toMatch(/"id" = EXCLUDED/);
    expect(ignoreSql).toMatch(/ ON CONFLICT \("id"\) DO NOTHING$/);
  });

  it("updates and deletes by key", async () => {
    const handle = typedTable(db, people);
    await handle.insert([
      { id: 1, name: "Ada" },
      { id: 2, name: "Grace", nickname: "Amazing" },
      { id: 3, name: "Katherine" },
    ]);
    const updated = await handle.update({
      keys: [1, 2],
      changes: { name: ["Ada L.", "Grace H."], nickname: [undefined, null], score: [7n, 8n] },
    });
    expect(updated.affectedRows).toBe(2);
    expect(await sqlRows("SELECT id, name, nickname, score FROM people ORDER BY id")).toEqual([
      { id: 1, name: "Ada L.", nickname: null, score: 7n },
      { id: 2, name: "Grace H.", nickname: null, score: 8n },
      { id: 3, name: "Katherine", nickname: null, score: 0n },
    ]);

    const deleted = await handle.delete({ keys: [1, 3] });
    expect(deleted.affectedRows).toBe(2);
    expect((await handle.all()).map(({ id }) => id)).toEqual([2]);

    await expect(handle.update({ keys: [2], changes: {} })).rejects.toThrow(
      "An update needs at least one change",
    );
    await expect(handle.update({ keys: [2, 2], changes: { name: ["a", "b"] } })).rejects.toThrow(
      "Duplicate key in update",
    );
    await expect(handle.update({ keys: [2], changes: { name: ["a", "b"] } })).rejects.toThrow(
      "has 2 values for 1 keys",
    );
    await expect(handle.delete({ keys: [] })).rejects.toThrow("needs at least one key");
  });

  it("addresses composite keys as objects", async () => {
    const handle = typedTable(db, entries);
    await handle.insert([
      { tenant: TENANT, entry_no: 1, memo: "first" },
      { tenant: TENANT, entry_no: 2, memo: "second" },
    ]);
    expectTypeOf<Parameters<typeof handle.get>[0]>().toEqualTypeOf<{
      tenant: string;
      entry_no: number;
    }>();
    expect(await handle.get({ tenant: TENANT, entry_no: 2 })).toEqual({
      tenant: TENANT,
      entry_no: 2,
      memo: "second",
    });
    await handle.update({
      keys: [{ tenant: TENANT, entry_no: 1 }],
      changes: { memo: ["after"] },
    });
    await handle.upsert([{ tenant: TENANT, entry_no: 2, memo: "replaced" }]);
    expect(await sqlRows("SELECT entry_no, memo FROM entries ORDER BY entry_no")).toEqual([
      { entry_no: 1, memo: "after" },
      { entry_no: 2, memo: "replaced" },
    ]);
    await handle.delete({ keys: [{ tenant: TENANT, entry_no: 1 }] });
    expect(await handle.all()).toEqual([{ tenant: TENANT, entry_no: 2, memo: "replaced" }]);
    await expect(handle.get(TENANT as never)).rejects.toThrow("must be an object");
  });

  it("works inside a transaction and rolls back with it", async () => {
    await expect(
      db.transaction(async (tx) => {
        const handle = typedTable(tx, people);
        await handle.insert([{ id: 1, name: "Ada" }]);
        expect(await handle.get(1)).toMatchObject({ name: "Ada" });
        throw new Error("roll back");
      }),
    ).rejects.toThrow("roll back");
    expect(await typedTable(db, people).all()).toEqual([]);

    await db.transaction(async (tx) => {
      await typedTable(tx, people).insert([{ id: 1, name: "Ada" }]);
    });
    expect(await typedTable(db, people).get(1)).toMatchObject({ name: "Ada" });
  });

  it("refuses key operations on a table without a key, and empty or unknown input", async () => {
    const handle = typedTable(db, notes);
    await handle.insert([{ body: "one" }, { body: "two" }]);
    expect((await handle.all({ orderBy: ["body"] })).map(({ body }) => body)).toEqual([
      "one",
      "two",
    ]);
    await expect(handle.upsert([{ body: "x" }])).rejects.toThrow("requires a table with a key");
    await expect(handle.get("one" as never)).rejects.toThrow("requires a table with a key");
    await expect(handle.delete({ keys: ["one" as never] })).rejects.toThrow(
      "requires a table with a key",
    );
    await expect(handle.insert([])).rejects.toThrow("at least one row");
    // A column the declaration does not have reaches SQL, which owns the error.
    await expect(
      typedTable(db, people).insert([{ id: 1, name: "Ada", extra: 1 } as never]),
    ).rejects.toMatchObject({ sqlState: "42703" });
  });

  it("round-trips column.array() as native JS arrays and rejects mixed number/bigint duplicate keys", async () => {
    const tagged = table("tagged", {
      id: column.integer().unique(),
      tags: column.array("text").nullable(),
      scores: column.array("integer"),
    });
    await db.migrate(schema([tagged]));
    const handle = typedTable(db, tagged);
    await handle.insert([
      { id: 1, tags: ["alpha", "beta"], scores: [10, 20] },
      { id: 2, tags: null, scores: [] },
    ]);
    expect(await handle.get(1)).toEqual({ id: 1, tags: ["alpha", "beta"], scores: [10, 20] });
    expect(await handle.get(2)).toEqual({ id: 2, tags: null, scores: [] });
    await handle.update({ keys: [1], changes: { tags: [["gamma", null]] } });
    expect(await handle.get(1)).toEqual({ id: 1, tags: ["gamma", null], scores: [10, 20] });
    // 1 and 1n refer to the same numeric key and must be rejected as duplicates.
    await expect(
      handle.update({ keys: [1, 1n as unknown as number], changes: { scores: [[1], [2]] } }),
    ).rejects.toThrow("Duplicate key");
  });
});

describe("typedTable keys address exactly the rows SQL equality does", () => {
  let db: MinnowDatabase;

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  });

  afterEach(async () => {
    await db.close();
  });

  const migrate = async (...tables: AnyTable[]) => {
    await db.migrate(schema(tables));
  };
  const sqlRows = async (sql: string, params: Array<string | number> = []) =>
    (await db.query(sql, params)).rows();

  const MICRO = "2026-03-04T05:06:07.890123";
  const MILLI = "2026-03-04T05:06:07.890000";

  describe.each([
    { kind: "column.timestamp()", at: () => column.timestamp(), zone: "" },
    { kind: "column.timestamptz()", at: () => column.timestamptz(), zone: "+00" },
    { kind: "column.datetime()", at: () => column.datetime(), zone: "Z" },
  ])("a $kind key with microseconds", ({ at, zone }) => {
    const events = table("events", { at: at().unique(), n: column.integer() });
    const copies = table("copies", { at: at().unique(), n: column.integer() });

    const seed = async () => {
      await migrate(events, copies);
      await db.execute(`INSERT INTO events (at, n) VALUES ($1, 1), ($2, 2)`, [
        MICRO + zone,
        MILLI + zone,
      ]);
      const handle = typedTable(db, events);
      const rows = await handle.all({ orderBy: ["n"] });
      const micro = nth(rows, 0);
      const milli = nth(rows, 1);
      // Both read as the same millisecond: a Date cannot tell them apart by value.
      expect(micro.at.getTime()).toBe(milli.at.getTime());
      return { handle, micro, milli };
    };
    const remaining = async () =>
      (await sqlRows("SELECT n FROM events ORDER BY n")).map(({ n }) => n);

    it("delete() with a read Date removes that row, not its millisecond twin", async () => {
      const { handle, micro } = await seed();
      expect((await handle.delete({ keys: [micro.at] })).affectedRows).toBe(1);
      expect(await remaining()).toEqual([2]);
    });

    it("update(), get() and all({ where }) with a read Date address that row", async () => {
      const { handle, micro, milli } = await seed();
      expect(await handle.get(micro.at)).toMatchObject({ n: 1 });
      expect(await handle.get(milli.at)).toMatchObject({ n: 2 });
      expect((await handle.all({ where: { at: micro.at } })).map(({ n }) => n)).toEqual([1]);
      expect((await handle.all({ where: { at: milli.at } })).map(({ n }) => n)).toEqual([2]);
      const updated = await handle.update({
        keys: [micro.at, milli.at],
        changes: { n: [10, 20] },
      });
      expect(updated.affectedRows).toBe(2);
      expect(await remaining()).toEqual([10, 20]);
      expect((await handle.get(micro.at))?.n).toBe(10);
    });

    it("accepts exact timestamp text as the key, filter and written value", async () => {
      const { handle } = await seed();
      expect(await handle.get(MICRO + zone)).toMatchObject({ n: 1 });
      expect((await handle.all({ where: { at: `${MICRO}Z` } })).map(({ n }) => n)).toEqual([1]);
      await handle.update({ keys: [MILLI], changes: { n: [20] } });
      await handle.delete({ keys: [`${MICRO}+00:00`] });
      expect(await remaining()).toEqual([20]);
      await handle.insert([{ at: "2026-03-04T05:06:07.890001", n: 3 }]);
      await handle.upsert([{ at: "2026-03-04T05:06:07.890001", n: 4 }]);
      expect((await handle.get("2026-03-04 05:06:07.890001"))?.n).toBe(4);
      expect(await remaining()).toEqual([4, 20]);
    });

    it("writes a read Date back with its microseconds on insert, upsert and update", async () => {
      const { micro, milli } = await seed();
      const target = typedTable(db, copies);
      await target.insert([{ at: micro.at, n: 1 }]);
      await target.upsert([{ at: milli.at, n: 2 }]);
      await target.upsert([{ at: micro.at, n: 3 }]);
      const copied = await sqlRows("SELECT at, n FROM copies ORDER BY n");
      expect(copied).toEqual([
        { at: `${MILLI}${zone === "" ? "" : "Z"}`, n: 2 },
        { at: `${MICRO}${zone === "" ? "" : "Z"}`, n: 3 },
      ]);
      // Rekeying the .890000 row to the read .890123 Date collides with the .890123 row; bound
      // as its millisecond, it would rekey the row onto itself instead.
      await expect(
        target.update({ keys: [milli.at], changes: { at: [micro.at] } }),
      ).rejects.toBeInstanceOf(UniqueViolationError);
      // A second handle (and a transaction's) honours a Date read through another handle.
      await db.transaction(async (tx) => {
        expect(await typedTable(tx, copies).get(micro.at)).toMatchObject({ n: 3 });
      });
    });

    it("treats a Date made or changed in JavaScript as the millisecond it holds", async () => {
      const { handle, micro } = await seed();
      // A copy holds only milliseconds: it addresses the .890000 row, as its value says.
      const copy = new Date(micro.at.getTime());
      expect(await handle.get(copy)).toMatchObject({ n: 2 });
      // A changed Date is the millisecond it now holds; while it holds the millisecond it was
      // read with, it is still the exact value it was read as.
      micro.at.setTime(micro.at.getTime());
      expect(await handle.get(micro.at)).toMatchObject({ n: 1 });
      micro.at.setTime(micro.at.getTime() + 1);
      expect(await handle.get(micro.at)).toBeUndefined();
      expect(await handle.get(new Date(micro.at.getTime() - 1))).toMatchObject({ n: 2 });
      micro.at.setTime(micro.at.getTime() - 1);
      expect(await handle.get(micro.at)).toMatchObject({ n: 1 });
    });

    it("rejects keys naming one timestamp twice and accepts microsecond neighbours", async () => {
      const { handle, micro, milli } = await seed();
      const cases: Array<[unknown, unknown]> = [
        [milli.at, new Date("2026-03-04T05:06:07.890Z")],
        [MILLI, new Date("2026-03-04T05:06:07.890Z")],
        [micro.at, MICRO],
        [`${MICRO}Z`, `${MICRO}+00:00`],
        [micro.at, nth(await handle.all({ where: { at: micro.at } }), 0).at],
      ];
      for (const [a, b] of cases) {
        await expect(
          handle.update({ keys: [a, b] as never, changes: { n: [7, 8] } }),
        ).rejects.toThrow(/Duplicate key in update: keys\[0\] and keys\[1\]/u);
        await expect(handle.delete({ keys: [a, b] as never })).rejects.toThrow(
          "Duplicate key in delete",
        );
      }
      expect(await remaining()).toEqual([1, 2]);
      await handle.update({ keys: [MICRO, milli.at], changes: { n: [5, 6] } });
      expect(await remaining()).toEqual([5, 6]);
    });
  });

  it("applies a written offset to TIMESTAMPTZ keys and discards it for TIMESTAMP, as SQL does", async () => {
    const zoned = table("zoned", { at: column.timestamptz().unique(), n: column.integer() });
    const wall = table("wall", { at: column.timestamp().unique(), n: column.integer() });
    await migrate(zoned, wall);
    const zonedHandle = typedTable(db, zoned);
    const wallHandle = typedTable(db, wall);
    await zonedHandle.insert([{ at: `${MICRO}Z`, n: 1 }]);
    await wallHandle.insert([{ at: MICRO, n: 1 }]);
    const shifted = "2026-03-04T07:06:07.890123+02:00";
    // SQL: the shifted text is the same instant, but not the same wall-clock time.
    expect(await zonedHandle.get(shifted)).toMatchObject({ n: 1 });
    expect(await wallHandle.get(shifted)).toBeUndefined();
    expect(await wallHandle.get(`${MICRO}+02:00`)).toMatchObject({ n: 1 });
    // Duplicates follow the same rule.
    await expect(
      zonedHandle.update({ keys: [shifted, `${MICRO}Z`], changes: { n: [2, 3] } }),
    ).rejects.toThrow("Duplicate key");
    await expect(
      wallHandle.update({ keys: [`${MICRO}+02:00`, MICRO], changes: { n: [2, 3] } }),
    ).rejects.toThrow("Duplicate key");
    await wallHandle.insert([{ at: "2026-03-04T07:06:07.890123", n: 2 }]);
    await wallHandle.update({ keys: [shifted, MICRO], changes: { n: [20, 10] } });
    expect(await sqlRows("SELECT at, n FROM wall ORDER BY at")).toEqual([
      { at: MICRO, n: 10 },
      { at: "2026-03-04T07:06:07.890123", n: 20 },
    ]);
  });

  it("addresses pre-1970 microsecond keys, where flooring to milliseconds matters", async () => {
    const early = table("early", { at: column.timestamp().unique(), n: column.integer() });
    await migrate(early);
    await db.execute(`INSERT INTO early (at, n) VALUES ($1, 1), ($2, 2), ($3, 3), ($4, 4)`, [
      "1969-12-31T23:59:59.999999",
      "1969-12-31T23:59:59.999000",
      "1970-01-01T00:00:00.000000",
      "1969-12-31T23:59:59.998999",
    ]);
    const handle = typedTable(db, early);
    const rows = await handle.all({ orderBy: ["n"] });
    // .999999 and .999000 floor to the same millisecond; .998999 floors to the one before.
    expect(rows.map(({ at }) => at.toISOString())).toEqual([
      "1969-12-31T23:59:59.999Z",
      "1969-12-31T23:59:59.999Z",
      "1970-01-01T00:00:00.000Z",
      "1969-12-31T23:59:59.998Z",
    ]);
    for (const row of rows) expect(await handle.get(row.at)).toMatchObject({ n: row.n });
    await expect(
      handle.delete({ keys: [nth(rows, 1).at, new Date("1969-12-31T23:59:59.999Z")] }),
    ).rejects.toThrow("Duplicate key");
    await handle.delete({ keys: [nth(rows, 0).at] });
    expect((await sqlRows("SELECT n FROM early ORDER BY n")).map(({ n }) => n)).toEqual([2, 3, 4]);
    await handle.delete({ keys: [nth(rows, 3).at, nth(rows, 1).at] });
    expect((await sqlRows("SELECT n FROM early ORDER BY n")).map(({ n }) => n)).toEqual([3]);
    await handle.delete({ keys: [nth(rows, 2).at] });
    expect(await handle.all()).toEqual([]);
  });

  it("addresses an infinite timestamp key through the Date a read returned", async () => {
    const bounds = table("bounds", { at: column.timestamptz().unique(), n: column.integer() });
    await migrate(bounds);
    await db.execute(`INSERT INTO bounds (at, n) VALUES ('infinity', 1), ('-infinity', 2)`);
    const handle = typedTable(db, bounds);
    const rows = await handle.all({ orderBy: [["n", "asc"]] });
    const high = nth(rows, 0);
    const low = nth(rows, 1);
    expect(Number.isNaN(high.at.getTime())).toBe(true);
    expect(await handle.get(low.at)).toMatchObject({ n: 2 });
    await handle.update({ keys: [high.at, low.at], changes: { n: [10, 20] } });
    await handle.delete({ keys: [high.at] });
    expect(await sqlRows("SELECT n FROM bounds")).toEqual([{ n: 20 }]);
  });

  it("addresses composite keys with a microsecond timestamp part", async () => {
    const ledger = table(
      "ledger",
      { tenant: column.uuid(), at: column.timestamp(), memo: column.string() },
      { primaryKey: ["tenant", "at"] },
    );
    await migrate(ledger);
    const handle = typedTable(db, ledger);
    expectTypeOf<TypedTableKey<typeof ledger>>().toEqualTypeOf<{
      tenant: string;
      at: Date | string;
    }>();
    await handle.insert([
      { tenant: TENANT, at: MICRO, memo: "micro" },
      { tenant: TENANT, at: MILLI, memo: "milli" },
    ]);
    const micro = nth(await handle.all({ where: { memo: "micro" } }), 0);
    await expect(
      handle.update({
        keys: [
          { tenant: TENANT, at: micro.at },
          { tenant: TENANT.toUpperCase(), at: MICRO },
        ],
        changes: { memo: ["a", "b"] },
      }),
    ).rejects.toThrow("Duplicate key");
    await handle.update({
      keys: [
        { tenant: TENANT.toUpperCase(), at: micro.at },
        { tenant: TENANT, at: MILLI },
      ],
      changes: { memo: ["micro2", "milli2"] },
    });
    await handle.delete({ keys: [{ tenant: TENANT, at: micro.at }] });
    expect(await sqlRows("SELECT memo FROM ledger")).toEqual([{ memo: "milli2" }]);
  });

  // Each case: a key column, a key `a` a row is written under, a key SQL holds equal to it, and
  // a key SQL holds distinct from it. SQL decides equality (`get` finds the row by each spelling);
  // the handle must then refuse the pair in one update or delete instead of keeping one change.
  const equalityCases: Array<{
    readonly name: string;
    /** The key column, already `.unique()`. */
    readonly key: () => AnyColumn;
    readonly a: unknown;
    readonly equal: readonly unknown[];
    readonly distinct: unknown;
    /** Spellings SQL holds distinct from `a` that match no row: never refused as duplicates. */
    readonly unmatched?: readonly unknown[];
  }> = [
    {
      name: "uuid case and spelling",
      key: () => column.uuid().unique(),
      a: "550e8400-e29b-41d4-a716-446655440000",
      equal: ["550E8400-E29B-41D4-A716-446655440000", "{550e8400e29b41d4a716446655440000}"],
      distinct: "550e8400-e29b-41d4-a716-446655440001",
    },
    {
      name: "numeric display scale",
      key: () => column.numeric().unique(),
      a: "1.0",
      equal: ["1.00", 1, "+01.000", 1n, " 1 "],
      distinct: "1.01",
    },
    {
      name: "numeric zero sign",
      key: () => column.numeric().unique(),
      a: "0",
      equal: ["-0", -0, "0.000", "-0.0"],
      distinct: "0.0001",
    },
    {
      name: "numeric with a declared scale",
      key: () => column.numeric({ precision: 10, scale: 2 }).unique(),
      a: "1.01",
      equal: ["1.010", 1.01],
      distinct: "1.02",
      // SQL compares a parameter unrounded: 1.005 is not the stored 1.01.
      unmatched: ["1.005", "1.0100001"],
    },
    {
      name: "real rounding",
      key: () => column.real().unique(),
      a: 1,
      equal: [1.000000001, "1.000000001", " 1.0 "],
      distinct: 1.5,
      unmatched: [1.0000001, "1.0000001"],
    },
    {
      // 1.0000000596046448 is the double 1 + 2^-24, the midpoint between the floats 1 and
      // 1 + 2^-23; its text lies above that midpoint, so strtof (one rounding) takes 1 + 2^-23,
      // where Math.fround (two roundings) would tie to the even 1.
      name: "real midpoint number rounds by its text",
      key: () => column.real().unique(),
      a: 1.0000001192092896,
      equal: [
        1.0000000596046448,
        "1.0000000596046448",
        // 1 + 3·2^-24, whose text lies below the midpoint: down to 1 + 2^-23, not up to even.
        1.0000001788139343,
        "1.0000001788139343",
        "0x1.000002p0",
      ],
      distinct: 1,
      // The exact midpoint text ties to even, 1 + 2^-22.
      unmatched: ["1.000000178813934326171875", 1.0000002384185791],
    },
    {
      name: "real exact midpoint text ties to even",
      key: () => column.real().unique(),
      a: 1,
      equal: ["1.000000059604644775390625", "0x1.000001p0", "0x.8p1", 1n, 1.000000001],
      distinct: 1.0000000596046448,
    },
    {
      name: "real negative midpoint",
      key: () => column.real().unique(),
      a: -1.0000001192092896,
      equal: [-1.0000000596046448, "-1.0000000596046448", " -1.0000000596046448 "],
      distinct: -1,
      unmatched: ["-1.000000059604644775390625"],
    },
    {
      name: "real float32 limits",
      key: () => column.real().unique(),
      a: 3.4028234663852886e38,
      equal: ["3.4028234663852886e38", "0x1.fffffep127", "340282346638528859811704183484516925440"],
      distinct: 1.1754943508222875e-38,
    },
    {
      name: "real least subnormal",
      key: () => column.real().unique(),
      a: 2 ** -149,
      equal: ["1e-45", 1e-45, "0x1p-149", 1.401298464324817e-45],
      distinct: 2 ** -148,
    },
    {
      name: "real infinities",
      key: () => column.real().unique(),
      a: Number.POSITIVE_INFINITY,
      equal: ["inf", "Infinity", " +INF ", "infinity"],
      distinct: Number.NEGATIVE_INFINITY,
      unmatched: ["-inf"],
    },
    {
      name: "real NaN",
      key: () => column.real().unique(),
      a: Number.NaN,
      equal: ["NaN", "nan", "nan(abc)", Number.NaN],
      distinct: Number.POSITIVE_INFINITY,
    },
    {
      name: "double hexadecimal and midpoints",
      key: () => column.double().unique(),
      a: 1,
      equal: ["0x1p0", "0x.8p1", 1n, " 1e0 "],
      distinct: 1 + 2 ** -52,
      // Between float32 neighbours is not equal for a double.
      unmatched: [1.0000000596046448, "1.000000059604644775390625"],
    },
    {
      name: "numeric bigint and trailing zeros",
      key: () => column.numeric().unique(),
      a: 10n,
      equal: ["10.00", 10, " +10.0 ", "1e1", "10"],
      distinct: 100n,
      unmatched: ["10.001", 1n],
    },
    {
      name: "numeric negative bigint",
      key: () => column.numeric().unique(),
      a: -10n,
      equal: ["-10.00", -10, "-1e1"],
      distinct: 10n,
    },
    {
      name: "numeric bigint zero",
      key: () => column.numeric().unique(),
      a: 0n,
      equal: ["-0.00", -0, 0, "0e5"],
      distinct: 1n,
    },
    {
      name: "numeric large bigint",
      key: () => column.numeric().unique(),
      a: 10000000000000000000000000n,
      equal: ["1e25", "10000000000000000000000000.000", 1e25],
      distinct: 10000000000000000000000001n,
    },
    {
      name: "real negative zero",
      key: () => column.real().unique(),
      a: 0,
      equal: [-0, "-0"],
      distinct: 1e-30,
    },
    {
      name: "double negative zero",
      key: () => column.double().unique(),
      a: 0,
      equal: [-0, "-0.0", 0n],
      distinct: 5e-324,
    },
    {
      name: "double NaN",
      key: () => column.double().unique(),
      a: Number.NaN,
      equal: ["NaN", Number.NaN],
      distinct: Number.POSITIVE_INFINITY,
    },
    {
      name: "bigint and number",
      key: () => column.bigint().unique(),
      a: 1n,
      equal: [1, "1", " +01 "],
      distinct: 2n,
    },
    {
      name: "integer and bigint",
      key: () => column.integer().unique(),
      a: 1,
      equal: [1n, "1"],
      distinct: 2,
    },
    {
      name: "smallint and bigint",
      key: () => column.smallint().unique(),
      a: 7,
      equal: [7n],
      distinct: -7,
    },
    {
      name: "bytea bytes",
      key: () => column.bytea().unique(),
      a: Uint8Array.of(1, 2),
      equal: [new Uint8Array([1, 2])],
      distinct: Uint8Array.of(1, 2, 0),
    },
    {
      name: "text",
      key: () => column.text().unique(),
      a: "a",
      equal: ["a"],
      distinct: "a ",
    },
    {
      name: "text and number",
      key: () => column.text().unique(),
      a: "1",
      equal: [1],
      distinct: "1.0",
    },
    {
      name: "date",
      key: () => column.date().unique(),
      a: "2026-01-02",
      equal: [" 2026-01-02 "],
      distinct: "2026-01-03",
    },
    {
      name: "time",
      key: () => column.time().unique(),
      a: "05:06:07",
      equal: ["5:06:07.000000", "5:06:07 AM", "05:06:07.0000004"],
      distinct: "17:06:07",
      unmatched: ["05:06:07.000001", "5:06:07 PM"],
    },
    {
      name: "interval span",
      key: () => column.interval().unique(),
      a: "1 day",
      equal: ["24 hours", "P1D"],
      distinct: "1 day 1 microsecond",
    },
  ];

  it.each(equalityCases)("refuses SQL-equal keys and keeps distinct ones: $name", async (c) => {
    const keyed = table("keyed", { k: c.key(), v: column.integer() });
    const booleans = table("booleans", { k: column.boolean().unique(), v: column.integer() });
    await migrate(keyed, booleans);
    const handle = typedTable(db, keyed) as unknown as ReturnType<typeof typedTable<AnyTable>> & {
      insert(rows: unknown[]): Promise<unknown>;
      get(key: unknown): Promise<Record<string, unknown> | undefined>;
      update(input: {
        keys: unknown[];
        changes: { v: number[] };
      }): Promise<{ affectedRows: number }>;
      delete(input: { keys: unknown[] }): Promise<{ affectedRows: number }>;
    };
    await handle.insert([{ k: c.a, v: 1 }]);
    for (const equal of c.equal) {
      // SQL's verdict: this spelling finds the row written under `a`.
      expect(await handle.get(equal), `get(${String(equal)})`).toMatchObject({ v: 1 });
      await expect(
        handle.update({ keys: [c.a, equal], changes: { v: [2, 3] } }),
        `update [a, ${String(equal)}]`,
      ).rejects.toThrow(/^Duplicate key in update/u);
      await expect(handle.delete({ keys: [equal, c.a] })).rejects.toThrow(
        /^Duplicate key in delete/u,
      );
    }
    for (const unmatched of c.unmatched ?? []) {
      expect(await handle.get(unmatched), `get(${String(unmatched)})`).toBeUndefined();
      const result = await handle.update({ keys: [c.a, unmatched], changes: { v: [1, 9] } });
      expect(result.affectedRows).toBe(1);
    }
    // The distinct key is a different row to SQL, and to the handle.
    expect(await handle.get(c.distinct)).toBeUndefined();
    await handle.insert([{ k: c.distinct, v: 2 }]);
    const updated = await handle.update({ keys: [c.a, c.distinct], changes: { v: [10, 20] } });
    expect(updated.affectedRows).toBe(2);
    expect(await handle.get(c.a)).toMatchObject({ v: 10 });
    expect(await handle.get(c.distinct)).toMatchObject({ v: 20 });
    expect((await handle.delete({ keys: [c.distinct, c.a] })).affectedRows).toBe(2);

    // Booleans have one spelling each.
    const flags = typedTable(db, booleans);
    await flags.insert([
      { k: true, v: 1 },
      { k: false, v: 2 },
    ]);
    await expect(flags.delete({ keys: [true, true] })).rejects.toThrow("Duplicate key");
    expect((await flags.update({ keys: [true, false], changes: { v: [3, 4] } })).affectedRows).toBe(
      2,
    );
  });

  it("refuses SQL-equal composite keys whose parts differ only in spelling", async () => {
    const entries = table(
      "entries",
      { tenant: column.uuid(), entry_no: column.bigint(), amount: column.numeric() },
      { primaryKey: ["tenant", "entry_no"] },
    );
    await migrate(entries);
    const handle = typedTable(db, entries);
    await handle.insert([
      { tenant: TENANT, entry_no: 1n, amount: "1.00" },
      { tenant: TENANT, entry_no: 2n, amount: "2.00" },
    ]);
    await expect(
      handle.update({
        keys: [
          { tenant: TENANT, entry_no: 1n },
          { tenant: TENANT.toUpperCase(), entry_no: 1n },
        ],
        changes: { amount: ["5", "6"] },
      }),
    ).rejects.toThrow("Duplicate key in update");
    await expect(
      handle.delete({
        keys: [
          { tenant: TENANT, entry_no: 1 as unknown as bigint },
          { tenant: TENANT, entry_no: 1n },
        ],
      }),
    ).rejects.toThrow("Duplicate key in delete");
    await handle.update({
      keys: [
        { tenant: TENANT.toUpperCase(), entry_no: 1n },
        { tenant: TENANT, entry_no: 2n },
      ],
      changes: { amount: ["5", "6"] },
    });
    expect(await sqlRows("SELECT entry_no, amount FROM entries ORDER BY entry_no")).toEqual([
      { entry_no: 1n, amount: "5" },
      { entry_no: 2n, amount: "6" },
    ]);
  });
});

describe("typedTable REAL and NUMERIC key parts in composite keys", () => {
  let db: MinnowDatabase;

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  });

  afterEach(async () => {
    await db.close();
  });

  it("refuses composite keys whose REAL or NUMERIC parts SQL holds equal", async () => {
    const readings = table(
      "readings",
      { amount: column.numeric(), level: column.real(), memo: column.string() },
      { primaryKey: ["amount", "level"] },
    );
    await db.migrate(schema([readings]));
    const handle = typedTable(db, readings) as unknown as {
      insert(rows: unknown[]): Promise<unknown>;
      update(input: { keys: unknown[]; changes: { memo: string[] } }): Promise<{
        affectedRows: number;
      }>;
      delete(input: { keys: unknown[] }): Promise<{ affectedRows: number }>;
    };
    await handle.insert([
      { amount: 10n, level: 1, memo: "one" },
      { amount: 10n, level: 1.0000001192092896, memo: "next" },
    ]);
    await expect(
      handle.update({
        keys: [
          { amount: 10n, level: 1.0000001192092896 },
          { amount: "10.00", level: 1.0000000596046448 },
        ],
        changes: { memo: ["a", "b"] },
      }),
    ).rejects.toThrow("Duplicate key in update");
    await expect(
      handle.delete({
        keys: [
          { amount: 10, level: "1" },
          { amount: 10n, level: "1.000000059604644775390625" },
        ],
      }),
    ).rejects.toThrow("Duplicate key in delete");
    // 1 and 1.0000000596046448 are distinct rows to SQL: both change.
    const updated = await handle.update({
      keys: [
        { amount: "10.00", level: 1 },
        { amount: 10n, level: 1.0000000596046448 },
      ],
      changes: { memo: ["ONE", "NEXT"] },
    });
    expect(updated.affectedRows).toBe(2);
    expect((await db.query("SELECT memo FROM readings ORDER BY level")).rows()).toEqual([
      { memo: "ONE" },
      { memo: "NEXT" },
    ]);
  });
});

describe("typedTable reads each caller value once", () => {
  // Astra re-audit #3: a composite key's getter was read by the duplicate check and again by
  // each predicate (3 times in update, 2 in delete). One returning 1 to the check and the float
  // midpoint 1.0000001192092896 afterwards passed the check as a distinct key, then bound two
  // predicates for the same row, and one key's update was silently lost.
  let db: MinnowDatabase;
  const readings = table(
    "readings",
    { amount: column.numeric(), level: column.real(), memo: column.string() },
    { primaryKey: ["amount", "level"] },
  );
  const MIDPOINT = 1.0000001192092896;
  interface Handle {
    insert(rows: unknown[]): Promise<unknown>;
    update(input: { keys: unknown[]; changes: { memo: string[] } }): Promise<{
      affectedRows: number;
    }>;
    delete(input: { keys: unknown[] }): Promise<{ affectedRows: number }>;
    get(key: unknown): Promise<unknown>;
    all(options: unknown): Promise<unknown[]>;
  }
  let handle: Handle;
  /** A key whose `level` is 1 on its first read and the midpoint on every later one. */
  const flipping = () => {
    const reads = { level: 0, amount: 0 };
    const key = {
      get amount() {
        reads.amount++;
        return 10n;
      },
      get level() {
        reads.level++;
        return reads.level === 1 ? 1 : MIDPOINT;
      },
    };
    return { key, reads };
  };
  const memos = async () =>
    (await db.query("SELECT level, memo FROM readings ORDER BY level")).rows();

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(schema([readings]));
    handle = typedTable(db, readings) as unknown as Handle;
    await handle.insert([
      { amount: 10n, level: 1, memo: "one" },
      { amount: 10n, level: MIDPOINT, memo: "next" },
    ]);
  });

  afterEach(async () => {
    await db.close();
  });

  it("update reads each key part once and writes exactly the keys it checked", async () => {
    const { key, reads } = flipping();
    const updated = await handle.update({
      keys: [key, { amount: 10n, level: MIDPOINT }],
      changes: { memo: ["ONE", "NEXT"] },
    });
    expect(reads).toEqual({ level: 1, amount: 1 });
    // The checked key was level 1: both rows change, each to its own value.
    expect(updated.affectedRows).toBe(2);
    expect(await memos()).toEqual([
      { level: 1, memo: "ONE" },
      { level: MIDPOINT, memo: "NEXT" },
    ]);
  });

  it("update refuses a duplicate whatever a getter returns after the check", async () => {
    // Read once as the midpoint: a duplicate of the second key, refused before any change.
    let levelReads = 0;
    const key = {
      amount: 10n,
      get level() {
        levelReads++;
        return levelReads === 1 ? MIDPOINT : 1;
      },
    };
    await expect(
      handle.update({
        keys: [key, { amount: 10n, level: MIDPOINT }],
        changes: { memo: ["A", "B"] },
      }),
    ).rejects.toThrow("Duplicate key in update");
    expect(levelReads).toBe(1);
    expect(await memos()).toEqual([
      { level: 1, memo: "one" },
      { level: MIDPOINT, memo: "next" },
    ]);
  });

  it("delete reads each key part once and deletes exactly the keys it checked", async () => {
    const { key, reads } = flipping();
    const deleted = await handle.delete({ keys: [key] });
    expect(reads).toEqual({ level: 1, amount: 1 });
    expect(deleted.affectedRows).toBe(1);
    expect(await memos()).toEqual([{ level: MIDPOINT, memo: "next" }]);
  });

  it("get reads each key part once", async () => {
    const { key, reads } = flipping();
    expect(await handle.get(key)).toEqual({ amount: "10", level: 1, memo: "one" });
    expect(reads).toEqual({ level: 1, amount: 1 });
  });

  it("all reads its limit once: a getter cannot pass the check and write other SQL text", async () => {
    let limitReads = 0;
    const options = {
      get limit() {
        limitReads++;
        // Valid for as many reads as a validation could take, then other SQL text.
        return limitReads <= 3 ? 1 : ("1; DELETE FROM readings" as unknown as number);
      },
    };
    expect(await handle.all(options)).toHaveLength(1);
    expect(limitReads).toBe(1);
    expect(await memos()).toHaveLength(2);
  });
});

describe("typedTable binds the key values it checked, whatever caller code changes later", () => {
  // Astra final audit P2: two distinct Date keys passed the duplicate check, then a getter in
  // `changes` ran `d1.setTime(d2.getTime())` before the predicates bound the caller's Date: both
  // predicates addressed d2's row and d1's update was silently lost. A Uint8Array key changed in
  // place did the same. Key parts are private copies now, taken before any caller code runs.
  let db: MinnowDatabase;
  const stamped = table("stamped", { at: column.datetime().unique(), label: column.string() });
  const blobs = table("blobs", { id: column.bytea().unique(), label: column.string() });
  const pairs = table(
    "pairs",
    { at: column.datetime(), id: column.bytea(), label: column.string() },
    { primaryKey: ["at", "id"] },
  );
  const tagged = table("tagged", {
    id: column.integer().unique(),
    scores: column.array("integer"),
  });

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(schema([stamped, blobs, pairs, tagged]));
  });

  afterEach(async () => {
    await db.close();
  });

  const labels = async (name: string) =>
    (await db.query(`SELECT label FROM ${name} ORDER BY label`)).rows().map(({ label }) => label);

  it("updates both Date keys when a changes getter makes the first equal the second", async () => {
    const d1 = new Date("2026-03-04T05:06:07.000Z");
    const d2 = new Date("2026-03-04T05:06:08.000Z");
    const handle = typedTable(db, stamped);
    await handle.insert([
      { at: d1, label: "a" },
      { at: d2, label: "b" },
    ]);
    const updated = await handle.update({
      keys: [d1, d2],
      changes: {
        get label() {
          d1.setTime(d2.getTime());
          return ["first", "second"];
        },
      },
    });
    expect(updated.affectedRows).toBe(2);
    expect(
      (await db.query("SELECT label FROM stamped ORDER BY at")).rows().map(({ label }) => label),
    ).toEqual(["first", "second"]);
    // The caller's Date is the caller's: it keeps the change the getter made.
    expect(d1.getTime()).toBe(d2.getTime());
  });

  it("updates the exact microsecond row of a read Date a changes getter moves", async () => {
    await db.execute(
      "INSERT INTO stamped (at, label) VALUES ($1, 'micro'), ($2, 'milli'), ($3, 'next')",
      ["2026-03-04T05:06:07.890123Z", "2026-03-04T05:06:07.890000Z", "2026-03-04T05:06:08.000000Z"],
    );
    const handle = typedTable(db, stamped);
    const read = await handle.all({ orderBy: ["label"] });
    const micro = nth(read, 0).at;
    const next = nth(read, 2).at;
    expect(nth(read, 0).label).toBe("micro");
    const updated = await handle.update({
      keys: [micro, next],
      changes: {
        get label() {
          micro.setTime(next.getTime());
          return ["MICRO", "NEXT"];
        },
      },
    });
    expect(updated.affectedRows).toBe(2);
    // The .890123 row changed, not its .890000 millisecond twin, and not `next` twice.
    expect(
      (await db.query("SELECT label FROM stamped ORDER BY at")).rows().map(({ label }) => label),
    ).toEqual(["milli", "MICRO", "NEXT"]);
  });

  it("updates both bytea keys when a changes getter rewrites the first one's bytes", async () => {
    const k1 = Uint8Array.of(1, 2);
    const k2 = Uint8Array.of(3, 4);
    const handle = typedTable(db, blobs);
    await handle.insert([
      { id: Uint8Array.of(1, 2), label: "a" },
      { id: Uint8Array.of(3, 4), label: "b" },
    ]);
    const updated = await handle.update({
      keys: [k1, k2],
      changes: {
        get label() {
          k1.set(k2);
          return ["first", "second"];
        },
      },
    });
    expect(updated.affectedRows).toBe(2);
    const rows = (await db.query("SELECT id, label FROM blobs ORDER BY label")).rows();
    expect(rows).toEqual([
      { id: Uint8Array.of(1, 2), label: "first" },
      { id: Uint8Array.of(3, 4), label: "second" },
    ]);
    expect([...k1]).toEqual([3, 4]);
  });

  it("binds composite Date and bytea parts as checked when a change value's getter moves them", async () => {
    const at = new Date("2026-03-04T05:06:07.000Z");
    const id = Uint8Array.of(1);
    const handle = typedTable(db, pairs);
    await handle.insert([
      { at, id: Uint8Array.of(1), label: "a" },
      { at, id: Uint8Array.of(2), label: "b" },
      { at: new Date(at.getTime() + 1000), id: Uint8Array.of(1), label: "c" },
    ]);
    const first = { at: new Date(at), id };
    const second = { at: new Date(at), id: Uint8Array.of(2) };
    // An index getter on a change array runs after the first column's predicates were bound.
    const late = ["A", "B"];
    Object.defineProperty(late, 0, {
      enumerable: true,
      get() {
        first.at.setTime(at.getTime() + 1000);
        id[0] = 2;
        return "A";
      },
    });
    const updated = await handle.update({
      keys: [first, second],
      changes: { label: late },
    });
    expect(updated.affectedRows).toBe(2);
    expect(await labels("pairs")).toEqual(["A", "B", "c"]);
  });

  it("deletes and gets by the key parts it checked", async () => {
    const handle = typedTable(db, blobs);
    await handle.insert([
      { id: Uint8Array.of(1), label: "a" },
      { id: Uint8Array.of(2), label: "b" },
    ]);
    const k1 = Uint8Array.of(1);
    const pending = handle.get(k1);
    k1[0] = 2;
    expect(await pending).toEqual({ id: Uint8Array.of(1), label: "a" });
    const k2 = Uint8Array.of(1);
    const deleting = handle.delete({ keys: [k2] });
    k2[0] = 2;
    expect((await deleting).affectedRows).toBe(1);
    expect(await labels("blobs")).toEqual(["b"]);
  });

  it("refuses a SharedArrayBuffer-backed bytea key before anything runs", async () => {
    const handle = typedTable(db, blobs);
    const shared = new Uint8Array(new SharedArrayBuffer(2));
    const execute = vi.spyOn(db, "execute");
    const query = vi.spyOn(db, "query");
    const refusal = /does not accept SharedArrayBuffer/u;
    await expect(handle.update({ keys: [shared], changes: { label: ["x"] } })).rejects.toThrow(
      refusal,
    );
    await expect(handle.delete({ keys: [shared] })).rejects.toThrow(refusal);
    await expect(handle.get(shared)).rejects.toThrow(refusal);
    expect(execute).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
  });

  it("inserts a Date value as read when a later row's getter moves it", async () => {
    const handle = typedTable(db, stamped);
    const d1 = new Date("2026-03-04T05:06:07.000Z");
    const d2 = new Date("2026-03-04T05:06:08.000Z");
    await handle.insert([
      { at: d1, label: "a" },
      {
        get at() {
          d1.setTime(d2.getTime());
          return d2;
        },
        label: "b",
      },
    ]);
    expect((await handle.all({ orderBy: ["label"] })).map(({ at }) => at.toISOString())).toEqual([
      "2026-03-04T05:06:07.000Z",
      "2026-03-04T05:06:08.000Z",
    ]);
  });

  it("binds an array value as checked when a later row's getter nests it", async () => {
    const handle = typedTable(db, tagged);
    const scores = [1, 2];
    await handle.insert([
      { id: 1, scores },
      {
        id: 2,
        get scores() {
          // Checked one-dimensional already: nesting it now must not reach the column.
          (scores as unknown[])[0] = [5];
          (scores as unknown[])[1] = [6];
          return [3];
        },
      },
    ]);
    expect(await handle.all()).toEqual([
      { id: 1, scores: [1, 2] },
      { id: 2, scores: [3] },
    ]);
  });

  it("snapshots and deduplicates cross-realm Date and Uint8Array keys", async () => {
    // Astra final audit P2: cross-realm Date and Uint8Array bypassed `instanceof` checks in
    // snapshotKeyPart / keyIdentity / bindTimestamp, allowing getter mutation to lose updates
    // and equal mixed-realm keys to slip past duplicate rejection.
    const foreignDate = (iso: string): Date =>
      vm.runInNewContext(`new Date(${JSON.stringify(iso)})`) as Date;
    const foreignBytes = (...values: number[]): Uint8Array =>
      vm.runInNewContext(`Uint8Array.of(${values.join(", ")})`) as Uint8Array;

    // 1. Cross-realm Date keys mutated in a changes getter
    const d1 = foreignDate("2026-03-04T05:06:07.000Z");
    const d2 = foreignDate("2026-03-04T05:06:08.000Z");
    expect(d1 instanceof Date).toBe(false);
    const stampedHandle = typedTable(db, stamped);
    await stampedHandle.insert([
      { at: d1, label: "a" },
      { at: d2, label: "b" },
    ]);
    const updatedDates = await stampedHandle.update({
      keys: [d1, d2],
      changes: {
        get label() {
          d1.setTime(d2.getTime());
          return ["first", "second"];
        },
      },
    });
    expect(updatedDates.affectedRows).toBe(2);
    expect(
      (await db.query("SELECT label FROM stamped ORDER BY at")).rows().map(({ label }) => label),
    ).toEqual(["first", "second"]);

    // Mixed-realm equal Date keys refused without any getter
    await expect(
      stampedHandle.update({
        keys: [new Date("2026-03-04T05:06:08.000Z"), foreignDate("2026-03-04T05:06:08.000Z")],
        changes: { label: ["x", "y"] },
      }),
    ).rejects.toThrow("Duplicate key in update");
    await expect(
      stampedHandle.delete({
        keys: [foreignDate("2026-03-04T05:06:08.000Z"), "2026-03-04T05:06:08.000Z"],
      }),
    ).rejects.toThrow("Duplicate key in delete");

    // 2. Cross-realm Uint8Array keys mutated in a changes getter
    const k1 = foreignBytes(1, 2);
    const k2 = foreignBytes(3, 4);
    expect(k1 instanceof Uint8Array).toBe(false);
    const blobsHandle = typedTable(db, blobs);
    await blobsHandle.insert([
      { id: foreignBytes(1, 2), label: "a" },
      { id: foreignBytes(3, 4), label: "b" },
    ]);
    const updatedBlobs = await blobsHandle.update({
      keys: [k1, k2],
      changes: {
        get label() {
          k1.set(k2);
          return ["first", "second"];
        },
      },
    });
    expect(updatedBlobs.affectedRows).toBe(2);
    expect(
      (await db.query("SELECT label FROM blobs ORDER BY id")).rows().map(({ label }) => label),
    ).toEqual(["first", "second"]);

    // Mixed-realm equal Uint8Array keys refused without any getter
    await expect(
      blobsHandle.update({
        keys: [Uint8Array.of(1, 2), foreignBytes(1, 2)],
        changes: { label: ["x", "y"] },
      }),
    ).rejects.toThrow("Duplicate key in update");
    await expect(
      blobsHandle.delete({
        keys: [foreignBytes(1, 2), Uint8Array.of(1, 2)],
      }),
    ).rejects.toThrow("Duplicate key in delete");

    // Cross-realm SharedArrayBuffer-backed Uint8Array refused
    const foreignShared = vm.runInNewContext(
      "new Uint8Array(new SharedArrayBuffer(2))",
    ) as Uint8Array;
    await expect(blobsHandle.get(foreignShared)).rejects.toThrow(
      /does not accept SharedArrayBuffer/u,
    );

    // Cross-realm Date rejected as composite key object
    const pairsHandle = typedTable(db, pairs);
    await expect(
      pairsHandle.get(foreignDate("2026-03-04T05:06:07.000Z") as unknown as never),
    ).rejects.toThrow("A composite key for pairs must be an object");

    // Cross-realm Uint8Array mutated by a later row's getter during insert
    const b1 = foreignBytes(9, 1);
    const b2 = foreignBytes(9, 2);
    await blobsHandle.insert([
      { id: b1, label: "first-bytea" },
      {
        get id() {
          b1.set(b2);
          return b2;
        },
        label: "second-bytea",
      },
    ]);
    expect(await blobsHandle.get(Uint8Array.of(9, 1))).toEqual({
      id: Uint8Array.of(9, 1),
      label: "first-bytea",
    });
    expect(await blobsHandle.get(Uint8Array.of(9, 2))).toEqual({
      id: Uint8Array.of(9, 2),
      label: "second-bytea",
    });
  });

  it("refuses detached and out-of-bounds Uint8Array keys instead of matching empty bytes", async () => {
    // Astra audit @ 6770d33e1: an out-of-bounds Uint8Array over a shrunk ResizableArrayBuffer
    // reports byteLength 0 and previously copied as empty bytes, updating the empty-bytea row.
    const blobsHandle = typedTable(db, blobs);
    await blobsHandle.insert([
      { id: new Uint8Array(0), label: "empty" },
      { id: Uint8Array.of(7, 8), label: "pair" },
    ]);

    interface ResizableBuffer extends ArrayBuffer {
      resize(newByteLength: number): void;
      transfer(): ArrayBuffer;
    }
    const ResizableArrayBuffer = ArrayBuffer as unknown as new (
      byteLength: number,
      options?: { maxByteLength: number },
    ) => ResizableBuffer;

    const resizable = new ResizableArrayBuffer(16, { maxByteLength: 32 });
    const oob = new Uint8Array(resizable, 8, 4);
    resizable.resize(4);

    const detachable = new ResizableArrayBuffer(4);
    const detached = new Uint8Array(detachable);
    detachable.transfer();

    const foreignOob = vm.runInNewContext(
      `(() => { const ab = new ArrayBuffer(16, { maxByteLength: 32 }); const u = new Uint8Array(ab, 8, 4); ab.resize(4); return u; })()`,
    ) as Uint8Array;
    const foreignDetached = vm.runInNewContext(
      `(() => { const ab = new ArrayBuffer(4); const u = new Uint8Array(ab); ab.transfer(); return u; })()`,
    ) as Uint8Array;

    const execute = vi.spyOn(db, "execute");
    const query = vi.spyOn(db, "query");
    for (const bad of [oob, detached, foreignOob, foreignDetached]) {
      await expect(
        blobsHandle.update({ keys: [bad], changes: { label: ["corrupted"] } }),
      ).rejects.toThrow(TypeError);
      await expect(blobsHandle.delete({ keys: [bad] })).rejects.toThrow(TypeError);
      await expect(blobsHandle.get(bad)).rejects.toThrow(TypeError);
      await expect(blobsHandle.insert([{ id: bad, label: "bad" }])).rejects.toThrow(TypeError);
      await expect(blobsHandle.all({ where: { id: bad } })).rejects.toThrow(TypeError);
    }
    expect(execute).not.toHaveBeenCalled();
    expect(query).not.toHaveBeenCalled();
    expect(await blobsHandle.get(new Uint8Array(0))).toEqual({
      id: new Uint8Array(0),
      label: "empty",
    });

    // A shrunk-but-still-in-bounds ResizableArrayBuffer view still works normally.
    const stillInBoundsBuf = new ResizableArrayBuffer(8, { maxByteLength: 16 });
    new Uint8Array(stillInBoundsBuf).set([0, 0, 7, 8, 9, 9]);
    const stillInBounds = new Uint8Array(stillInBoundsBuf, 2);
    stillInBoundsBuf.resize(4);
    expect(await blobsHandle.get(stillInBounds)).toEqual({
      id: Uint8Array.of(7, 8),
      label: "pair",
    });
  });
});

describe("typedTable key identity agrees with the engine's parameter input", () => {
  const SEEDS = seedsFor("next-typed-table-key-identity", [0x7a61, 0x51f3]);
  /** A handle on a `.unique()` key whose executor never runs: delete() refuses duplicates first. */
  const handleFor = (key: AnyColumn) =>
    typedTable(
      {
        query: () => Promise.reject(new Error("no query expected")),
        execute: () => Promise.resolve({ affectedRows: 0 } as never),
      },
      table("k", { k: key }),
    ) as unknown as { delete(input: { keys: unknown[] }): Promise<unknown> };
  const refusesPair = async (
    handle: ReturnType<typeof handleFor>,
    a: unknown,
    b: unknown,
  ): Promise<boolean> => {
    try {
      await handle.delete({ keys: [a, b] });
      return false;
    } catch (error) {
      if (error instanceof TypeError && error.message.startsWith("Duplicate key")) return true;
      throw error;
    }
  };

  /** The exact decimal text of a finite double. */
  const exactDecimal = (d: number): string => {
    const view = new DataView(new ArrayBuffer(8));
    view.setFloat64(0, Math.abs(d));
    const high = view.getUint32(0);
    const biased = (high >>> 20) & 0x7ff;
    let n = (BigInt(high & 0xfffff) << 32n) | BigInt(view.getUint32(4));
    if (biased !== 0) n |= 1n << 52n;
    const k = (biased === 0 ? 1 : biased) - 1075;
    const sign = d < 0 ? "-" : "";
    if (k >= 0) return `${sign}${String(n << BigInt(k))}`;
    const digits = String(n * 5n ** BigInt(-k)).padStart(-k + 1, "0");
    return `${sign}${digits.slice(0, k)}.${digits.slice(k)}`;
  };
  const f32 = new Float32Array(1);
  const f32Bits = new Uint32Array(f32.buffer);
  /** Spellings around the float32 with bits `bits` and its next neighbour up in magnitude. */
  const floatSpellings = (bits: number): unknown[] => {
    f32Bits[0] = bits;
    const f = f32[0] ?? 0;
    f32Bits[0] = bits + 1;
    const g = f32[0] ?? 0;
    if (!Number.isFinite(f) || !Number.isFinite(g)) return [f, String(f)];
    const mid = (f + g) / 2;
    return [
      f,
      g,
      mid,
      String(mid),
      exactDecimal(mid),
      ` ${exactDecimal(mid)}0 `,
      mid.toExponential(20),
      mid.toExponential(8),
      String(f),
      Math.fround(mid),
      -mid,
      String(-mid),
      Number.isSafeInteger(f) ? BigInt(f) : f,
    ];
  };

  it.each(SEEDS)(
    "REAL and DOUBLE keys collide exactly when floatParameter agrees (seed %i)",
    async (seed) => {
      const real = handleFor(column.real().unique());
      const double = handleFor(column.double().unique());
      const bound = (kind: "float32" | "float64", value: unknown): number | undefined => {
        try {
          return floatParameter({ kind }, value as never);
        } catch {
          return undefined;
        }
      };
      const sqlEqual = (x: number | undefined, y: number | undefined): boolean | undefined =>
        x === undefined || y === undefined
          ? undefined
          : (Number.isNaN(x) && Number.isNaN(y)) || x === y;
      await fc.assert(
        fc.asyncProperty(
          fc.oneof(
            fc.integer({ min: 0, max: 0x7f7fffff }),
            fc.integer({ min: 0x3f7ffff0, max: 0x3f800010 }),
            fc.integer({ min: 0, max: 64 }),
          ),
          fc.boolean(),
          fc.nat(),
          fc.nat(),
          async (bits, negative, i, j) => {
            const spellings = floatSpellings(negative ? (bits | 0x80000000) >>> 0 : bits);
            const a = spellings[i % spellings.length];
            const b = spellings[j % spellings.length];
            for (const [handle, kind] of [
              [real, "float32"],
              [double, "float64"],
            ] as const) {
              const equal = sqlEqual(bound(kind, a), bound(kind, b));
              if (equal === undefined) continue; // SQL refuses the statement either way.
              expect(await refusesPair(handle, a, b), `${kind} ${String(a)} vs ${String(b)}`).toBe(
                equal,
              );
            }
          },
        ),
        { seed, numRuns: 4000 },
      );
    },
  );

  it.each(SEEDS)(
    "NUMERIC keys collide exactly when their values are equal (seed %i)",
    async (seed) => {
      const numeric = handleFor(column.numeric().unique());
      /** coefficient × 10^-scale, compared exactly: PostgreSQL's numeric equality ignores scale. */
      const value = (text: string): readonly [bigint, number] => {
        const [whole = "", fraction = ""] = text.replace("-", "").split(".");
        const coefficient = BigInt(`${whole}${fraction}` || "0");
        return [text.startsWith("-") ? -coefficient : coefficient, fraction.length];
      };
      const equalValues = (x: string, y: string): boolean => {
        const [cx, sx] = value(x);
        const [cy, sy] = value(y);
        return cx * 10n ** BigInt(sy) === cy * 10n ** BigInt(sx);
      };
      await fc.assert(
        fc.asyncProperty(
          fc.bigInt({ min: -(10n ** 30n), max: 10n ** 30n }),
          fc.integer({ min: 0, max: 4 }),
          fc.integer({ min: 0, max: 4 }),
          fc.integer({ min: 0, max: 3 }),
          fc.integer({ min: 0, max: 3 }),
          async (base, zerosA, zerosB, formA, formB) => {
            // Both sides spell `base` (or base + 1 on the right, for distinct pairs) four ways.
            const spell = (n: bigint, zeros: number, form: number): [unknown, string] => {
              const plain = String(n);
              const scaled = zeros === 0 ? plain : `${plain}.${"0".repeat(zeros)}`;
              if (form === 0) return [n, plain];
              if (form === 1) return [scaled, scaled];
              if (form === 2 && Number.isSafeInteger(Number(n))) return [Number(n), plain];
              return [` +${scaled.replace("-", "")} `.replace("+", n < 0n ? "-" : "+"), scaled];
            };
            for (const right of [base, base + 1n, base * 10n]) {
              const [a, textA] = spell(base, zerosA, formA);
              const [b, textB] = spell(right, zerosB, formB);
              expect(await refusesPair(numeric, a, b), `${String(a)} vs ${String(b)}`).toBe(
                equalValues(textA, textB),
              );
            }
          },
        ),
        { seed, numRuns: 2000 },
      );
    },
  );
});

describe("typedTable array and JSON columns", () => {
  let db: MinnowDatabase;

  const tagged = table("tagged", {
    id: column.integer().unique(),
    tags: column.array("text").nullable(),
    scores: column.array("integer"),
    meta: column.jsonb().nullable(),
    doc: column.json(),
  });

  beforeEach(async () => {
    db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await db.migrate(schema([tagged]));
  });

  afterEach(async () => {
    await db.close();
  });

  it("writes one-dimensional arrays, empty and with nulls, and refuses nested ones", async () => {
    const handle = typedTable(db, tagged);
    await handle.insert([
      { id: 1, tags: [], scores: [1, null, 3], doc: "{}" },
      { id: 2, tags: [null], scores: [], doc: "[]" },
    ]);
    expect(await handle.all()).toMatchObject([
      { id: 1, tags: [], scores: [1, null, 3] },
      { id: 2, tags: [null], scores: [] },
    ]);
    const execute = vi.spyOn(db, "execute");
    const nested = [
      [1, 2],
      [3, 4],
    ] as unknown as number[];
    await expect(handle.insert([{ id: 3, scores: nested, doc: "{}" }])).rejects.toThrow(
      'tagged.scores in rows[0] is a multidimensional array, but column.array("integer") values are one-dimensional',
    );
    await expect(handle.upsert([{ id: 1, scores: nested, doc: "{}" }])).rejects.toThrow(TypeError);
    await expect(
      handle.update({ keys: [1, 2], changes: { scores: [[5], nested] } }),
    ).rejects.toThrow("tagged.scores change 1 is a multidimensional array");
    await expect(
      handle.update({ keys: [1], changes: { tags: [[["x"]] as unknown as string[]] } }),
    ).rejects.toThrow(TypeError);
    expect(execute).not.toHaveBeenCalled();
    expect(await handle.get(1)).toMatchObject({ scores: [1, null, 3] });
  });

  it("refuses to read a multidimensional array SQL stored into a one-dimensional column", async () => {
    await db.execute(`INSERT INTO tagged (id, scores, doc) VALUES (1, $1, '{}')`, [
      [
        [1, 2],
        [3, 4],
      ],
    ]);
    const handle = typedTable(db, tagged);
    await expect(handle.get(1)).rejects.toThrow("tagged.scores read is a multidimensional array");
    await expect(handle.all()).rejects.toThrow(TypeError);
  });

  it("filters JSON, JSONB and array columns by null only", async () => {
    const handle = typedTable(db, tagged);
    await handle.insert([
      { id: 1, tags: ["a"], scores: [], meta: '{"a": 1}', doc: "{}" },
      { id: 2, tags: null, scores: [], meta: null, doc: "{}" },
    ]);
    expectTypeOf<TypedTableFilter<typeof tagged>["meta"]>().toEqualTypeOf<null | undefined>();
    expectTypeOf<TypedTableFilter<typeof tagged>["tags"]>().toEqualTypeOf<null | undefined>();
    expectTypeOf<TypedTableFilter<typeof tagged>["doc"]>().toEqualTypeOf<undefined>();
    expectTypeOf<TypedTableFilter<typeof tagged>["id"]>().toEqualTypeOf<number | undefined>();
    expectTypeOf<TypedTableFilter<typeof people>["joined"]>().toEqualTypeOf<
      Date | string | null | undefined
    >();
    expect((await handle.all({ where: { meta: null } })).map(({ id }) => id)).toEqual([2]);
    expect((await handle.all({ where: { tags: null } })).map(({ id }) => id)).toEqual([2]);
    expect((await handle.all({ where: { tags: undefined } })).map(({ id }) => id)).toEqual([1, 2]);

    const query = vi.spyOn(db, "query");
    // @ts-expect-error -- SQL has no equality for JSONB values here.
    await expect(handle.all({ where: { meta: '{"a": 1}' } })).rejects.toThrow(
      "A where filter on jsonb column tagged.meta takes only null (IS NULL)",
    );
    // @ts-expect-error -- nor for arrays.
    await expect(handle.all({ where: { tags: ["a"] } })).rejects.toThrow(
      "A where filter on array column tagged.tags takes only null",
    );
    // @ts-expect-error -- nor for JSON.
    await expect(handle.all({ where: { doc: "{}" } })).rejects.toThrow(TypeError);
    expect(query).not.toHaveBeenCalled();
  });
});
