import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { MinnowDatabase, column, schema, table } from "@minnowdb/core";
import { CamelCasePlugin, Kysely, type Expression } from "kysely";
import { describe, expect, expectTypeOf, it } from "vitest";
import { createKysely } from "./create-kysely.js";
import { MinnowDialect } from "./dialect.js";
import { jsonBuildNullableObject } from "./helpers.js";
import {
  jsonBuildNullableObject as indexJsonBuildNullableObject,
  type MinnowAggregateFunction,
  type MinnowFixedScalarFunction,
  type MinnowValueScalarFunction,
} from "./index.js";
import type {
  MinnowAggregateFunction as SchemaAggregateFunction,
  MinnowFixedScalarFunction as SchemaFixedScalarFunction,
  MinnowValueScalarFunction as SchemaValueScalarFunction,
} from "./schema.js";

const joinSchema = schema([
  table("users", {
    id: column.integer().unique(),
    name: column.string(),
    nickname: column.string().nullable(),
  }),
  table("orders", {
    id: column.integer().unique(),
    owner_id: column.integer().nullable(),
    total: column.integer(),
  }),
]);

describe("jsonBuildNullableObject", () => {
  it("is re-exported from the package root", () => {
    expect(indexJsonBuildNullableObject).toBe(jsonBuildNullableObject);
  });

  it("returns parsed objects on matched aliased LEFT JOINs and null on misses with json: parse", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(joinSchema);
    const db = createKysely({
      driver: database,
      schema: joinSchema,
      resultDecoding: { json: "parse" },
    });

    await db
      .insertInto("users")
      .values([
        { id: 1, name: "Alice", nickname: "Ali" },
        { id: 2, name: "Bob", nickname: null },
      ])
      .execute();
    await db
      .insertInto("orders")
      .values([
        { id: 10, owner_id: 1, total: 100 },
        { id: 20, owner_id: 2, total: 200 },
        { id: 30, owner_id: null, total: 300 },
        { id: 40, owner_id: 999, total: 400 },
      ])
      .execute();

    const query = db
      .selectFrom("orders")
      .leftJoin("users as owner", "owner.id", "orders.owner_id")
      .select((eb) => [
        "orders.id",
        jsonBuildNullableObject(eb, "owner.id", {
          id: eb.ref("owner.id").$notNull(),
          name: eb.ref("owner.name").$notNull(),
          nickname: eb.ref("owner.nickname"),
        }).as("owner"),
      ])
      .orderBy("orders.id");

    expectTypeOf<Awaited<ReturnType<typeof query.execute>>>().toEqualTypeOf<
      Array<{
        id: number;
        owner: { id: number; name: string; nickname: string | null } | null;
      }>
    >();

    const compiled = query.compile();
    expect(compiled.sql).toMatch(/case when "owner"\."id" is not null then JSON_OBJECT\(/i);
    expect(compiled.sql).not.toContain("json_build_object");

    expect(await query.execute()).toEqual([
      { id: 10, owner: { id: 1, name: "Alice", nickname: "Ali" } },
      { id: 20, owner: { id: 2, name: "Bob", nickname: null } },
      { id: 30, owner: null },
      { id: 40, owner: null },
    ]);

    await db.destroy();
    await database.close();
  });

  it("works without resultDecoding and with an Expression keyColumn", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(joinSchema);
    const db = createKysely({ driver: database, schema: joinSchema });

    await db.insertInto("users").values({ id: 1, name: "Alice", nickname: null }).execute();
    await db
      .insertInto("orders")
      .values([
        { id: 10, owner_id: 1, total: 100 },
        { id: 20, owner_id: null, total: 200 },
      ])
      .execute();

    const query = db
      .selectFrom("orders")
      .leftJoin("users", "users.id", "orders.owner_id")
      .select((eb) => [
        "orders.id",
        jsonBuildNullableObject(eb, eb.ref("users.id"), {
          id: eb.ref("users.id"),
          name: eb.ref("users.name"),
        }).as("customer"),
      ])
      .orderBy("orders.id");

    expectTypeOf<Awaited<ReturnType<typeof query.execute>>>().toEqualTypeOf<
      Array<{
        id: number;
        customer: { id: number | null; name: string | null } | null;
      }>
    >();

    const rows = await query.execute();
    expect(rows).toHaveLength(2);
    expect(rows[0]?.id).toBe(10);
    expect(typeof rows[0]?.customer).toBe("string");
    expect(JSON.parse(rows[0]?.customer as unknown as string)).toEqual({ id: 1, name: "Alice" });
    expect(rows[1]).toEqual({ id: 20, customer: null });

    await db.destroy();
    await database.close();
  });

  it("transforms column references through Kysely plugins such as CamelCasePlugin", async () => {
    const camelSchema = schema([
      table("account_owner", {
        owner_id: column.integer().unique(),
        display_name: column.string(),
      }),
      table("order_item", {
        item_id: column.integer().unique(),
        owner_id: column.integer().nullable(),
      }),
    ]);
    interface CamelDb {
      accountOwner: { ownerId: number; displayName: string };
      orderItem: { itemId: number; ownerId: number | null };
    }

    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    await database.migrate(camelSchema);
    const db = new Kysely<CamelDb>({
      dialect: new MinnowDialect({
        driver: database,
        schema: camelSchema,
        resultDecoding: { json: "parse" },
      }),
    }).withPlugin(new CamelCasePlugin());

    await db.insertInto("accountOwner").values({ ownerId: 7, displayName: "Ada" }).execute();
    await db
      .insertInto("orderItem")
      .values([
        { itemId: 1, ownerId: 7 },
        { itemId: 2, ownerId: null },
      ])
      .execute();

    const rows = await db
      .selectFrom("orderItem")
      .leftJoin("accountOwner as owner", "owner.ownerId", "orderItem.ownerId")
      .select((eb) => [
        "orderItem.itemId",
        jsonBuildNullableObject(eb, "owner.ownerId", {
          id: eb.ref("owner.ownerId").$notNull(),
          name: eb.ref("owner.displayName").$notNull(),
        }).as("owner"),
      ])
      .orderBy("orderItem.itemId")
      .execute();

    expect(rows).toEqual([
      { itemId: 1, owner: { id: 7, name: "Ada" } },
      { itemId: 2, owner: null },
    ]);

    await db.destroy();
    await database.close();
  });

  it("rejects undefined shape entries consistently with jsonBuildObject", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    const db = createKysely({ driver: database, schema: joinSchema });

    expect(() =>
      db
        .selectFrom("orders")
        .leftJoin("users as owner", "owner.id", "orders.owner_id")
        .select((eb) =>
          jsonBuildNullableObject(eb, "owner.id", {
            missing: undefined,
          } as unknown as Record<string, Expression<unknown>>).as("owner"),
        ),
    ).toThrow("Missing JSON object expression: missing");

    await db.destroy();
    await database.close();
  });
});

describe("exported Minnow function-name unions", () => {
  it("exports scalar, value-scalar, and aggregate function unions from schema and index", () => {
    expectTypeOf<MinnowFixedScalarFunction>().toEqualTypeOf<SchemaFixedScalarFunction>();
    expectTypeOf<MinnowValueScalarFunction>().toEqualTypeOf<SchemaValueScalarFunction>();
    expectTypeOf<MinnowAggregateFunction>().toEqualTypeOf<SchemaAggregateFunction>();

    const fixed: MinnowFixedScalarFunction = "lower";
    const value: MinnowValueScalarFunction = "coalesce";
    const agg: MinnowAggregateFunction = "count";
    expect([fixed, value, agg]).toEqual(["lower", "coalesce", "count"]);
  });
});
