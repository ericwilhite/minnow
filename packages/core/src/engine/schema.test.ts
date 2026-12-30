/**
 * Pure unit tests for the shared schema DSL (`engine/schema.ts`), wire codec
 * (`engine/schema-wire.ts`), Standard Schema validation, and engine-free `planMigration()`.
 * End-to-end 1.0 execution of migrations lives in `next/testing/schema-dsl-parity.test.ts`,
 * `next/testing/catalog-*.test.ts`, `next/testing/circular-fk-migration.test.ts`,
 * `next/testing/migration-deps.test.ts`, and `next/testing/timestamp-kind.test.ts`.
 */
import { describe, expect, expectTypeOf, it } from "vitest";
import type { Catalog } from "./catalog.js";
import {
  column,
  declaredForeignKeys,
  isDestructiveStep,
  planMigration,
  schema,
  table,
  validateArrayColumnValue,
  view,
  type InferInsertRow,
  type InferRow,
  type InferUpdateChanges,
} from "./schema.js";
import { deserializeSchema, serializeSchema } from "./schema-wire.js";

const people = table("people", {
  name: column.string().unique(),
  score: column.number(),
  joined: column.datetime().nullable(),
});

const generatedRows = table("generated_rows", {
  id: column.integer().unique(),
  field_id: column.string(),
  ticket_number: column.integer(),
  version: column.integer(),
  offline_key: column
    .string()
    .generatedSql("field_id || ':' || CAST(ticket_number AS TEXT) || ':' || CAST(version AS TEXT)"),
});

const notes = table("notes", {
  id: column.number().unique().autoIncrement(),
  slug: column.uuid().defaultSql("gen_random_uuid()"),
  status: column.string().default("draft"),
  created: column.datetime().defaultSql("CURRENT_TIMESTAMP"),
  body: column.string(),
  tags: column.string().nullable(),
});

const machines = table("machines", {
  name: column.string().unique(),
  state: column.enum(["off", "idle", "running"]),
  mode: column.enum(["auto", "manual"]).nullable(),
});

function invalidColumnChainsAreRejectedByTypeScript(): void {
  // @ts-expect-error nullable unique keys are invalid by construction
  column.number().nullable().unique();
  // @ts-expect-error nullable columns do not take backfills
  column.string().nullable().backfill("x");
  // @ts-expect-error auto-increment is only available after a numeric unique key is declared
  column.number().autoIncrement();
  // @ts-expect-error SET NULL requires a nullable child column
  column.number().references("parents", "id", { onDelete: "set null" });
  // @ts-expect-error defaults are catalog values or SQL expressions, never JavaScript callbacks
  column.string().default(() => "generated");
}

describe("schema DSL", () => {
  it("infers select, insert, and update types at compile time", () => {
    expectTypeOf<InferRow<typeof people>>().toEqualTypeOf<{
      name: string;
      score: number;
      joined: Date | null;
    }>();
    expectTypeOf<InferInsertRow<typeof people>>().toEqualTypeOf<
      { name: string; score: number } & { joined?: Date | null }
    >();
    expectTypeOf<InferUpdateChanges<typeof people>>().toEqualTypeOf<{
      name?: string;
      score?: number;
      joined?: Date | null;
    }>();
  });

  it("excludes generated columns from insert and update types", () => {
    expectTypeOf<InferRow<typeof generatedRows>>().toEqualTypeOf<{
      id: number;
      field_id: string;
      ticket_number: number;
      version: number;
      offline_key: string;
    }>();
    expectTypeOf<InferInsertRow<typeof generatedRows>>().toExtend<{
      id: number;
      field_id: string;
      ticket_number: number;
      version: number;
    }>();
    expectTypeOf<InferUpdateChanges<typeof generatedRows>>().toEqualTypeOf<{
      id?: number;
      field_id?: string;
      ticket_number?: number;
      version?: number;
    }>();
    expect(generatedRows.columns.offline_key.isGenerated).toBe(true);
    const badInsert: InferInsertRow<typeof generatedRows> = {
      id: 1,
      field_id: "field",
      ticket_number: 2,
      version: 3,
      // @ts-expect-error callers cannot provide generated values
      offline_key: "wrong",
    };
    // @ts-expect-error callers cannot update generated values
    const badUpdate: InferUpdateChanges<typeof generatedRows> = { offline_key: "wrong" };
    expect([badInsert, badUpdate]).toHaveLength(2);
  });

  it("rejects invalid table and schema definitions explicitly", () => {
    expect(invalidColumnChainsAreRejectedByTypeScript).toBeTypeOf("function");
    expect(() =>
      table("bad", { a: column.number().unique(), b: column.string().unique() }),
    ).toThrow("may name at most one unique column");
    expect(() =>
      table("bad", {
        a: (
          column.number().nullable() as unknown as {
            unique(): ReturnType<typeof column.number>;
          }
        ).unique(),
      }),
    ).toThrow("unique column must not be nullable");
    expect(() => schema([people, people])).toThrow("Duplicate table in schema: people");
    expect(() => schema([table("a", { x: column.number().references("missing", "y") })])).toThrow(
      "Relation target does not exist: a.x -> missing.y",
    );
    expect(() => table(" ", { id: column.number() })).toThrow("Table name cannot start or end");
    expect(() => table("bad", { "": column.number() })).toThrow("Column name cannot be empty");
    expect(() =>
      schema([
        table("parents", { id: column.number(), label: column.string().unique() }),
        table("children", { parent: column.number().references("parents", "id") }),
      ]),
    ).toThrow("Relation target must be the unique key");
    expect(() =>
      schema([
        table("parents", { id: column.string().unique() }),
        table("children", { parent: column.number().references("parents", "id") }),
      ]),
    ).toThrow("Relation types must match");
  });

  it("validates rows through the Standard Schema interface", () => {
    const valid = people["~standard"].validate({ name: "Ada", score: 1, joined: null });
    expect("value" in valid).toBe(true);
    const invalid = people["~standard"].validate({ score: "high", extra: 1 });
    if ("issues" in invalid) {
      expect(invalid.issues.map(({ path }) => path[0]).sort()).toEqual(["extra", "name", "score"]);
    } else {
      expect.unreachable("expected issues");
    }
    const invalidScalars = table("values", {
      id: column.number(),
      at: column.datetime(),
    })["~standard"].validate({ id: Number.NaN, at: new Date(Number.NaN) });
    expect(
      "issues" in invalidScalars ? invalidScalars.issues.map(({ path }) => path[0]) : [],
    ).toEqual(["id", "at"]);
  });
});

describe("SQL-domain and composite-key schema declarations", () => {
  const accounts = table(
    "accounts",
    {
      tenant_id: column.uuid(),
      account_no: column.integer(),
      balance: column.numeric({ precision: 12, scale: 2 }).default("0"),
      profile: column.jsonb().nullable(),
      state: column.sqlEnum("account_state", ["open", "closed"]).default("open"),
      tags: column.array("text").nullable(),
    },
    { primaryKey: ["tenant_id", "account_no"] },
  );

  it("retains exact read/write types and lets updates rekey the primary key", () => {
    expectTypeOf<InferRow<typeof accounts>>().toEqualTypeOf<{
      tenant_id: string;
      account_no: number;
      balance: string;
      profile: string | null;
      state: "open" | "closed";
      tags: Array<string | null> | null;
    }>();
    expectTypeOf<InferInsertRow<typeof accounts>>().toEqualTypeOf<
      {
        tenant_id: string;
        account_no: number;
      } & {
        balance?: string | number;
        profile?: string | null;
        state?: "open" | "closed";
        tags?: ReadonlyArray<string | null> | null;
      }
    >();
    expectTypeOf<InferUpdateChanges<typeof accounts>>().toEqualTypeOf<{
      tenant_id?: string;
      account_no?: number;
      balance?: string | number;
      profile?: string | null;
      state?: "open" | "closed";
      tags?: ReadonlyArray<string | null> | null;
    }>();
  });

  it("rejects malformed domain metadata and values at declaration or validation time", () => {
    expect(() => column.numeric({ precision: 2, scale: 3 })).toThrow(
      "Invalid NUMERIC domain metadata",
    );
    expect(() => column.array("  ")).toThrow("ARRAY element type must be a trimmed non-empty name");
    expect(() => column.array(column.integer() as unknown as string)).toThrow(
      /column\.array\(\) expects a SQL element type name string/i,
    );
    expect(() =>
      table("bad_uuid", {
        id: column.integer().unique(),
        value: column.uuid().default("not-a-uuid"),
      }),
    ).toThrow("Invalid UUID value");
    const integers = table("integers", { id: column.integer().unique() });
    expect(integers["~standard"].validate({ id: 1.5 })).toEqual({
      issues: [{ message: "Expected safe integer", path: ["id"] }],
    });
  });

  it("validates column.array() values as one-dimensional, as their type says", () => {
    const tagged = table("tagged", {
      tags: column.array("text").nullable(),
      scores: column.array("integer"),
      grid: column.array("integer[]").nullable(),
    });
    expectTypeOf<InferRow<typeof tagged>["scores"]>().toEqualTypeOf<Array<number | null>>();
    const validate = (row: unknown) => tagged["~standard"].validate(row);
    expect(validate({ tags: ["a", null], scores: [] })).toEqual({
      value: { tags: ["a", null], scores: [] },
    });
    expect(validate({ tags: null, scores: [1, null, 3] })).toMatchObject({ value: {} });
    expect(
      validate({
        scores: [
          [1, 2],
          [3, 4],
        ],
      }),
    ).toEqual({
      issues: [
        {
          message:
            'tagged.scores is a multidimensional array, but column.array("integer") values are one-dimensional',
          path: ["scores"],
        },
      ],
    });
    expect(validate({ tags: [["a"]], scores: [1] })).toMatchObject({
      issues: [{ path: ["tags"] }],
    });
    expect(validate({ scores: [], grid: [[1], [2]] })).toMatchObject({ value: {} });

    expect(() => validateArrayColumnValue(tagged.columns.scores, [[1]], "ctx")).toThrow(TypeError);
    expect(() => validateArrayColumnValue(tagged.columns.scores, [1, null], "ctx")).not.toThrow();
    expect(() => validateArrayColumnValue(tagged.columns.scores, null, "ctx")).not.toThrow();
    expect(() => validateArrayColumnValue(tagged.columns.tags, [], "ctx")).not.toThrow();
  });

  it("round-trips domains, primary keys, and composite relations through the wire", () => {
    const entries = table(
      "entries",
      {
        tenant_id: column.uuid(),
        account_no: column.integer(),
        entry_no: column.integer(),
      },
      {
        primaryKey: ["tenant_id", "account_no", "entry_no"],
        foreignKeys: [
          {
            name: "entries_account_fkey",
            columns: ["tenant_id", "account_no"],
            references: { table: "accounts", columns: ["tenant_id", "account_no"] },
            onDelete: "cascade",
          },
        ],
      },
    );
    const restored = deserializeSchema(serializeSchema(schema([accounts, entries])));
    expect(restored.tables[0]?.primaryKey).toEqual(["tenant_id", "account_no"]);
    expect(restored.tables[0]?.columns.balance?.sqlDomain).toEqual({
      kind: "numeric",
      precision: 12,
      scale: 2,
    });
    expect(restored.tables[1]?.foreignKeys).toEqual(entries.foreignKeys);
  });
});

describe("column defaults", () => {
  it("carries literal and SQL default specs on builders", () => {
    expect(notes.columns.id.defaultSpec).toEqual({ kind: "autoincrement" });
    expect(notes.columns.status.defaultSpec).toEqual({ kind: "literal", value: "draft" });
    expect(notes.columns.created.defaultSpec).toEqual({
      kind: "expression",
      sql: "CURRENT_TIMESTAMP",
    });
    expect(notes.columns.body.defaultSpec).toBeUndefined();
    expect(notes.columns.id.hasDefault).toBe(true);
    expect(notes.columns.body.hasDefault).toBe(false);
    expect(notes.columns.slug.defaultSpec).toEqual({
      kind: "expression",
      sql: "gen_random_uuid()",
    });
    expect(notes.columns.slug.hasDefault).toBe(true);
    const replaced = column.string().defaultSql("lower('generated')").default("literal");
    expect(replaced.defaultSpec).toEqual({ kind: "literal", value: "literal" });
  });

  it("rejects invalid default combinations explicitly", () => {
    expect(table("nullable_default", { a: column.string().default("x").nullable() })).toBeDefined();
    expect(
      table("nullable_sql", { a: column.string().defaultSql("lower('X')").nullable() }),
    ).toBeDefined();
    expect(() =>
      table("bad", {
        a: (
          column.number() as unknown as {
            autoIncrement(): ReturnType<typeof column.number>;
          }
        ).autoIncrement(),
        b: column.string(),
      }),
    ).toThrow("Auto-increment requires the unique key column");
    expect(
      table("constant_key", { a: column.string().unique().default("constant") }),
    ).toBeDefined();
    expect(() =>
      (column.string() as unknown as { autoIncrement: () => unknown }).autoIncrement(),
    ).toThrow("Auto-increment requires a number column");
    expect(() => column.datetime().default("later" as unknown as Date)).toThrow("valid Date");
    expect(() => column.number().default(Number.NaN)).toThrow("finite number");
    expect(() => column.string().defaultSql(" now()")).toThrow(
      "Default SQL must be a trimmed non-empty expression",
    );
  });

  it("makes default-bearing columns optional in insert rows", () => {
    type Insert = InferInsertRow<typeof notes>;
    const minimal: Insert = { body: "hi" };
    const explicit: Insert = { body: "hi", id: 5, status: "posted", tags: null };
    expect([minimal, explicit]).toBeDefined();
    // @ts-expect-error body has no default and stays required
    const missing: Insert = { id: 1 };
    expect(missing).toBeDefined();

    const nullableDefault = table("nullable_default_type", {
      body: column.string(),
      status: column.string().default("draft").nullable(),
    });
    type NullableDefaultInsert = InferInsertRow<typeof nullableDefault>;
    const omitted: NullableDefaultInsert = { body: "omitted" };
    const explicitNull: NullableDefaultInsert = { body: "null", status: null };
    expect([nullableDefault, omitted, explicitNull]).toBeDefined();
  });

  it("accepts omitted default-bearing columns through the Standard Schema validator", () => {
    const valid = notes["~standard"].validate({ body: "hi" });
    expect("value" in valid).toBe(true);
    const invalid = notes["~standard"].validate({});
    if ("issues" in invalid) {
      expect(invalid.issues.map(({ path }) => path[0])).toEqual(["body"]);
    } else {
      expect.unreachable("expected issues");
    }
  });

  it("round-trips every default spec through the wire format", () => {
    const rebuilt = deserializeSchema(serializeSchema(schema([notes])));
    const rebuiltColumns = rebuilt.tables[0]?.columns ?? {};
    expect(
      Object.fromEntries(
        Object.entries(rebuiltColumns).map(([name, definition]) => [
          name,
          definition.defaultSpec ?? null,
        ]),
      ),
    ).toEqual({
      id: { kind: "autoincrement" },
      slug: { kind: "expression", sql: "gen_random_uuid()" },
      status: { kind: "literal", value: "draft" },
      created: { kind: "expression", sql: "CURRENT_TIMESTAMP" },
      body: null,
      tags: null,
    });
    expect(rebuiltColumns.id?.isUnique).toBe(true);
  });
});

describe("enum columns", () => {
  it("infers literal unions for select, insert, and update types", () => {
    expectTypeOf<InferRow<typeof machines>>().toEqualTypeOf<{
      name: string;
      state: "off" | "idle" | "running";
      mode: "auto" | "manual" | null;
    }>();
    expectTypeOf<InferInsertRow<typeof machines>>().toEqualTypeOf<
      { name: string; state: "off" | "idle" | "running" } & {
        mode?: "auto" | "manual" | null;
      }
    >();
    expectTypeOf<InferUpdateChanges<typeof machines>>().toEqualTypeOf<{
      name?: string;
      state?: "off" | "idle" | "running";
      mode?: "auto" | "manual" | null;
    }>();
    // @ts-expect-error a value outside the enum is a compile error
    const bad: InferInsertRow<typeof machines> = { name: "m", state: "paused" };
    expect(bad).toBeDefined();
  });

  it("carries the value set on the builder and keeps defaults literal", () => {
    expect(machines.columns.state.enumValues).toEqual(["off", "idle", "running"]);
    expect(machines.columns.state.type).toBe("string");
    const defaulted = column.enum(["open", "closed"]).default("open");
    expect(defaulted.defaultSpec).toEqual({ kind: "literal", value: "open" });
    expect(defaulted.hasDefault).toBe(true);
    expect(defaulted.enumValues).toEqual(["open", "closed"]);
  });

  it("rejects invalid enum declarations explicitly", () => {
    expect(() => column.enum([] as unknown as ["x"])).toThrow("at least one value");
    expect(() => column.enum(["a", "a"])).toThrow("Duplicate enum value");
    expect(() => column.enum([""])).toThrow("non-empty strings");
    expect(() => table("bad", { state: column.enum(["a", "b"]).default("c" as "a") })).toThrow(
      "Default must be one of the enum values",
    );
  });

  it("validates membership through the Standard Schema interface", () => {
    const valid = machines["~standard"].validate({ name: "m", state: "idle", mode: null });
    expect("value" in valid).toBe(true);
    const invalid = machines["~standard"].validate({ name: "m", state: "paused" });
    if ("issues" in invalid) {
      expect(invalid.issues).toEqual([
        { message: "Expected one of: off, idle, running", path: ["state"] },
      ]);
    } else {
      expect.unreachable("expected issues");
    }
  });

  it("round-trips enum values through the wire format", () => {
    const rebuilt = deserializeSchema(serializeSchema(schema([machines])));
    const rebuiltColumns = rebuilt.tables[0]?.columns ?? {};
    expect(rebuiltColumns.state?.enumValues).toEqual(["off", "idle", "running"]);
    expect(rebuiltColumns.state?.type).toBe("string");
    expect(rebuiltColumns.mode?.enumValues).toEqual(["auto", "manual"]);
    expect(rebuiltColumns.mode?.isNullable).toBe(true);
    expect(rebuiltColumns.name?.enumValues).toBeUndefined();
  });
});

describe("constraints, views, and backfills declaration and wire round trips", () => {
  const ACTIVE_SQL = `SELECT id, status FROM customers WHERE status = 'active'`;
  const withView = (sql: string) =>
    schema([table("customers", { id: column.number().unique(), status: column.string() })], {
      views: [
        view("active_customers", {
          sql,
          columns: { id: column.number(), status: column.string() },
        }),
      ],
    });

  it("refuses set null on a non-nullable column and derives canonical FK names", () => {
    expect(() =>
      table("children", {
        id: column.number().unique(),
        parent_id: column.number().references("parents", "id", { onDelete: "set null" as never }),
      }),
    ).toThrow("ON DELETE SET NULL requires a nullable column: children.parent_id");

    const children = table("children", {
      id: column.number().unique(),
      parent_id: column.number().references("parents", "id"),
    });
    expect(declaredForeignKeys(children).map((key) => key.name)).toEqual([
      "children_parent_id_fkey",
    ]);
  });

  it("rejects malformed check declarations at table definition", () => {
    expect(() =>
      table("t", { id: column.number().unique() }, { checks: [{ name: "a", sql: "  " }] }),
    ).toThrow("CHECK a in table t has no expression");
    expect(() =>
      table(
        "t",
        { id: column.number().unique() },
        {
          checks: [
            { name: "a", sql: "id > 0" },
            { name: "a", sql: "id < 9" },
          ],
        },
      ),
    ).toThrow("Duplicate CHECK in table t: a");
    expect(() =>
      table(
        "t",
        { id: column.number().unique(), parent_id: column.number() },
        {
          foreignKeys: [
            {
              name: "same_name",
              columns: ["parent_id"],
              references: { table: "t", columns: ["id"] },
            },
          ],
          checks: [{ name: "same_name", sql: "parent_id >= 0" }],
        },
      ),
    ).toThrow("Duplicate constraint in table t: same_name");
  });

  it("preserves referential actions and checks across serialization", () => {
    const original = schema([
      table("parents", { id: column.number().unique(), label: column.string() }),
      table(
        "children",
        {
          id: column.number().unique(),
          parent_id: column
            .number()
            .nullable()
            .references("parents", "id", { onDelete: "set null" }),
        },
        { checks: [{ name: "positive_id", sql: "id > 0" }] },
      ),
    ]);
    const restored = deserializeSchema(serializeSchema(original));
    const children = restored.tables[1];
    const declared = original.tables[1];
    if (children === undefined || declared === undefined) {
      expect.unreachable("children table missing");
    }
    expect(children.checks).toEqual([{ name: "positive_id", sql: "id > 0" }]);
    expect(children.columns.parent_id?.reference).toEqual({
      table: "parents",
      column: "id",
      onDelete: "set null",
      enforced: true,
    });
    expect(declaredForeignKeys(children)).toEqual(declaredForeignKeys(declared));
  });

  it("rejects malformed view declarations and round-trips views through the wire", () => {
    expect(() =>
      schema([table("customers", { id: column.number().unique(), status: column.string() })], {
        views: [
          view("customers", { sql: `SELECT id FROM customers`, columns: { id: column.number() } }),
        ],
      }),
    ).toThrow("Duplicate name in schema: customers");
    expect(() => view("v", { sql: "  ", columns: { a: column.number() } })).toThrow(
      "View v has no query",
    );
    expect(() => view("v", { sql: "SELECT 1", columns: {} })).toThrow(
      "View v needs at least one column",
    );
    expect(() =>
      view("v", { sql: "SELECT 1 AS a", columns: { a: column.number().unique() } }),
    ).toThrow("A view column cannot be a unique key: v.a");
    expect(() =>
      view("v", { sql: "SELECT 1 AS a", columns: { a: column.number().default(1) } }),
    ).toThrow("A view column cannot have a default: v.a");

    const restored = deserializeSchema(serializeSchema(withView(ACTIVE_SQL)));
    const restoredView = restored.views[0];
    if (restoredView === undefined) expect.unreachable("view missing");
    expect(restoredView.name).toBe("active_customers");
    expect(restoredView.sql).toBe(ACTIVE_SQL);
    expect(Object.keys(restoredView.columns)).toEqual(["id", "status"]);
  });

  it("rejects mismatched backfills and round-trips frozen backfill values", () => {
    expect(() =>
      table("t", { id: column.number().unique(), n: column.number().backfill("x" as never) }),
    ).toThrow("Backfill value must be a number: t.n");
    expect(() =>
      table("t", {
        id: column.number().unique(),
        tier: column.enum(["free", "paid"]).backfill("gold" as never),
      }),
    ).toThrow("Backfill value must be one of: free, paid");
    expect(() =>
      table("t", {
        id: column.number().unique(),
        s: (
          column.string().nullable() as unknown as {
            backfill(value: string): ReturnType<typeof column.string>;
          }
        ).backfill("x"),
      }),
    ).toThrow("A nullable column needs no backfill: t.s");

    const backfilled = schema([
      table("notes", {
        id: column.number().unique(),
        body: column.string(),
        status: column.string().backfill("archived"),
      }),
    ]);
    const restored = deserializeSchema(serializeSchema(backfilled));
    expect(restored.tables[0]?.columns.status?.backfillValue).toBe("archived");
    expect(restored.tables[0]?.columns.status?.isNullable).toBe(false);
  });
});

describe("planning a migration without engine access", () => {
  const handBuilt: Catalog = {
    tables: [
      {
        name: "notes",
        managed: true,
        uniqueKeyColumnId: "col-id",
        columns: [
          {
            id: "col-id",
            name: "id",
            type: "number",
            nullable: false,
            defaultValue: { kind: "autoincrement" },
            isAutoIncrementing: true,
          },
          {
            id: "col-body",
            name: "body",
            type: "string",
            nullable: false,
            isAutoIncrementing: false,
          },
        ],
        foreignKeys: [],
        checks: [],
        triggers: [],
      },
    ],
    views: [],
  };

  const notesTable = () =>
    table("notes", { id: column.number().unique().autoIncrement(), body: column.string() });

  it("plans an add-column from a hand-built catalog", () => {
    const plan = planMigration(
      handBuilt,
      schema([
        table("notes", {
          id: column.number().unique().autoIncrement(),
          body: column.string(),
          note: column.string().nullable(),
        }),
      ]),
    );
    expect(plan.steps.length).toBe(1);
    const [step] = plan.steps;
    if (step?.kind !== "add-column") expect.unreachable("expected an add-column step");
    expect(step.tableName).toBe("notes");
    expect(step.columnName).toBe("note");
    expect(step.definition.type).toBe("string");
    expect(step.definition.isNullable).toBe(true);
  });

  it("plans a rename through the stable column id, not the name", () => {
    const plan = planMigration(
      handBuilt,
      schema([
        table("notes", {
          id: column.number().unique().autoIncrement(),
          content: column.string().renamedFrom("body"),
        }),
      ]),
    );
    expect(plan.steps).toEqual([
      { kind: "rename-column", tableName: "notes", from: "body", to: "content" },
    ]);
  });

  it("rejects two rename targets claiming the same catalog column", () => {
    expect(() =>
      planMigration(
        handBuilt,
        schema([
          table("notes", {
            id: column.number().unique().autoIncrement(),
            content: column.string().renamedFrom("body"),
            duplicate: column.string().renamedFrom("body"),
          }),
        ]),
      ),
    ).toThrow("Rename source is used more than once: notes.body");
  });

  it("plans nothing when the catalog already matches", () => {
    expect(planMigration(handBuilt, schema([notesTable()])).steps).toEqual([]);
  });

  it("plans creation parents-first while keeping unrelated tables in declaration order", () => {
    const plan = planMigration(
      { tables: [], views: [] },
      schema([
        table("z", { id: column.number().unique() }),
        table("child", {
          id: column.number().unique(),
          parent_id: column.number().references("parent", "id"),
        }),
        table("parent", { id: column.number().unique() }),
        table("a", { id: column.number().unique() }),
      ]),
    );
    expect(
      plan.steps.map((step) => (step.kind === "create-table" ? step.table.name : step.kind)),
    ).toEqual(["z", "parent", "child", "a"]);
  });

  it("plans a view replacement against a catalog that already has one", () => {
    const withView: Catalog = {
      ...handBuilt,
      views: [
        {
          name: "recent",
          sql: "SELECT id FROM notes",
          columns: [
            { id: "v-id", name: "id", type: "number", nullable: true, isAutoIncrementing: false },
          ],
          managed: true,
        },
      ],
    };
    const declared = view("recent", {
      sql: "SELECT id FROM notes WHERE id > 10",
      columns: { id: column.number() },
    });
    const plan = planMigration(withView, schema([notesTable()], { views: [declared] }));
    expect(plan.steps).toEqual([{ kind: "replace-view", view: declared }]);

    const same = view("recent", { sql: "SELECT id FROM notes", columns: { id: column.number() } });
    expect(planMigration(withView, schema([notesTable()], { views: [same] })).steps).toEqual([]);
    const other = view("other", { sql: "SELECT id FROM notes", columns: { id: column.number() } });
    expect(planMigration(withView, schema([notesTable()], { views: [other] })).steps).toEqual([
      { kind: "replace-view", view: other },
      { kind: "drop-view", viewName: "recent" },
    ]);
    const unmanaged: Catalog = {
      ...withView,
      views: withView.views.map((v) => ({ ...v, managed: false })),
    };
    expect(planMigration(unmanaged, schema([notesTable()], { views: [other] })).steps).toEqual([
      { kind: "replace-view", view: other },
    ]);
  });

  it("plans a destructive step from a hand-built catalog, and flags it as one", () => {
    const plan = planMigration(
      handBuilt,
      schema([table("notes", { id: column.number().unique().autoIncrement() })]),
    );
    expect(plan.steps).toEqual([{ kind: "drop-column", tableName: "notes", columnName: "body" }]);
    expect(plan.steps.filter(isDestructiveStep)).toHaveLength(1);
  });

  it("still refuses what cannot be planned at all", () => {
    expect(() =>
      planMigration(
        handBuilt,
        schema([
          table("notes", {
            id: column.number().unique().autoIncrement(),
            body: column.number(),
          }),
        ]),
      ),
    ).toThrow("Column types cannot change");
  });

  it("reads the columns a stored expression uses from the catalog, not by parsing it", () => {
    const guarded = (columns: readonly string[] | undefined, generated?: readonly string[]) => {
      const [notesRec] = handBuilt.tables;
      if (notesRec === undefined) expect.unreachable("notes missing");
      return {
        ...handBuilt,
        tables: [
          {
            ...notesRec,
            columns: [
              ...notesRec.columns,
              {
                id: "col-title",
                name: "title",
                type: "string",
                nullable: false,
                isAutoIncrementing: false,
              },
              {
                id: "col-slug",
                name: "slug",
                type: "string",
                nullable: false,
                isAutoIncrementing: false,
                generatedValue: {
                  kind: "stored",
                  sql: "not parsed",
                  ...(generated === undefined ? {} : { columns: generated }),
                },
              },
            ],
            checks: [
              {
                name: "has_body",
                sql: "not parsed",
                ...(columns === undefined ? {} : { columns }),
              },
            ],
          },
        ],
      } satisfies Catalog;
    };
    const declared = (columns: Record<string, ReturnType<typeof column.string>>) =>
      schema([
        table(
          "notes",
          {
            id: column.number().unique().autoIncrement(),
            ...columns,
            slug: column.string().generatedSql("not parsed"),
          },
          { checks: [{ name: "has_body", sql: "not parsed" }] },
        ),
      ]);
    const listed = guarded(["body"], ["body"]);

    expect(planMigration(listed, declared({ body: column.string() })).steps).toEqual([
      { kind: "drop-column", tableName: "notes", columnName: "title" },
    ]);
    expect(
      planMigration(
        listed,
        declared({ body: column.string(), headline: column.string().renamedFrom("title") }),
      ).steps,
    ).toEqual([{ kind: "rename-column", tableName: "notes", from: "title", to: "headline" }]);
    expect(() => planMigration(listed, declared({ title: column.string() }))).toThrow(
      "CHECK has_body still uses this column: notes.body",
    );
    expect(() =>
      planMigration(
        listed,
        declared({ title: column.string(), content: column.string().renamedFrom("body") }),
      ),
    ).toThrow("CHECK has_body prevents renaming notes.body");
    expect(() =>
      planMigration(guarded([], ["body"]), declared({ title: column.string() })),
    ).toThrow("Generated column slug still uses this column: notes.body");
    expect(() =>
      planMigration(
        guarded([], ["body"]),
        declared({ title: column.string(), content: column.string().renamedFrom("body") }),
      ),
    ).toThrow("Generated column slug prevents renaming notes.body");

    expect(() =>
      planMigration(guarded(undefined, ["body"]), declared({ body: column.string() })),
    ).toThrow("CHECK has_body cannot be re-read, so notes.title is not droppable");
    expect(() =>
      planMigration(
        guarded(["body"], undefined),
        declared({ body: column.string(), headline: column.string().renamedFrom("title") }),
      ),
    ).toThrow("Generated column slug cannot be re-read, so notes.title cannot be renamed");
  });
});
