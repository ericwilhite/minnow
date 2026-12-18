/**
 * `typedTable()` against a real 1.0 `MinnowDatabase`: every handle operation is checked against
 * what plain SQL reads back, so the handle cannot drift from the engine it renders SQL for.
 */
import { afterEach, beforeEach, describe, expect, expectTypeOf, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { MinnowError } from "../../minnow-error.js";
import { UniqueViolationError } from "../access/modify.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { MinnowDatabase } from "./database.js";
import { typedTable } from "./typed-table.js";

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
