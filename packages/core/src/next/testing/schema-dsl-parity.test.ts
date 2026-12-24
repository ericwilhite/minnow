import { describe, expect, expectTypeOf, it } from "vitest";
import { planNativeSchema, type NativeBackfillOptions } from "../../engine/migration-backfill.js";
import { nativeMigrationHooks } from "../lower/native-migration-hooks.js";
import {
  column,
  isDestructiveStep,
  planMigration,
  type PlanMigrationOptions,
  schema,
  table,
  view,
  type InferInsertRow,
  type InferRow,
  type InferUpdateChanges,
} from "../../engine/schema.js";
import { MinnowDatabase as LegacyMinnowDatabase } from "../../engine/database.js";
import { MemoryBlockStore } from "../../storage/memory.js";
import { deserializeSchema, serializeSchema } from "../../engine/schema-wire.js";
import { INT64_MAX, INT64_MIN } from "../types.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimBackend, SimDisk } from "../storage/sim-disk.js";
import { openOwner, type Owner } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import type { CatalogOwnerEngine } from "../owner/compose.js";

async function connectClient(owner: Owner): Promise<{
  readonly client: MinnowDatabaseClient;
  readonly close: () => Promise<void>;
}> {
  const channel = new MessageChannel();
  const protocol = new ProtocolClient();
  owner.accept(channel.port2);
  await protocol.connect(channel.port1);
  const client = new MinnowDatabaseClient(protocol, {
    ready: Promise.resolve(),
    status: () => (protocol.connected ? "ready" : "connecting"),
    close: async () => {
      channel.port1.close();
      channel.port2.close();
    },
  });
  return { client, close: () => client.close() };
}

describe("1.0 Schema DSL full parity", () => {
  describe("column builders, aliases, type inference, and Standard Schema validation", () => {
    it("infers exact TypeScript select, insert, and update types for all 1.0 builders and aliases", () => {
      const records = table(
        "typed_records",
        {
          small_id: column.smallint().unique(),
          big_id: column.bigint(),
          big_opt: column.bigint().nullable(),
          big_def: column.bigint().default(9_007_199_254_740_993n),
          ratio: column.real(),
          payload: column.bytea(),
          payload_opt: column.bytea().nullable(),
          label: column.text(),
          score: column.double(),
          created_at: column.timestamptz(),
        },
        {
          indexes: [
            { name: "idx_typed_big_id", columns: ["big_id"], unique: true },
            {
              name: "idx_typed_ratio_desc",
              columns: [{ column: "ratio", direction: "desc", nulls: "last" }],
            },
          ],
        },
      );

      expect(records.indexes).toHaveLength(2);
      expectTypeOf<InferRow<typeof records>>().toEqualTypeOf<{
        small_id: number;
        big_id: bigint;
        big_opt: bigint | null;
        big_def: bigint;
        ratio: number;
        payload: Uint8Array;
        payload_opt: Uint8Array | null;
        label: string;
        score: number;
        created_at: Date;
      }>();

      expectTypeOf<InferInsertRow<typeof records>>().toEqualTypeOf<
        {
          small_id: number;
          big_id: bigint | number;
          ratio: number;
          payload: Uint8Array;
          label: string;
          score: number;
          created_at: Date;
        } & {
          big_opt?: bigint | number | null;
          big_def?: bigint | number;
          payload_opt?: Uint8Array | null;
        }
      >();

      expectTypeOf<InferUpdateChanges<typeof records>>().toEqualTypeOf<{
        small_id?: number | undefined;
        big_id?: bigint | number | undefined;
        big_opt?: bigint | number | null | undefined;
        big_def?: bigint | number | undefined;
        ratio?: number | undefined;
        payload?: Uint8Array | undefined;
        payload_opt?: Uint8Array | null | undefined;
        label?: string | undefined;
        score?: number | undefined;
        created_at?: Date | undefined;
      }>();
    });

    it("validates smallint, bigint, real, and bytea ranges and values in defaults, backfills, and Standard Schema", () => {
      // smallint range [-32768, 32767]
      expect(() => column.smallint().default(-32_768)).not.toThrow();
      expect(() => column.smallint().default(32_767)).not.toThrow();
      expect(() => column.smallint().default(-32_769)).toThrow(/SMALLINT/u);
      expect(() => column.smallint().default(32_768)).toThrow(/SMALLINT/u);
      expect(() => column.smallint().default(1.5)).toThrow(/SMALLINT/u);
      expect(() => table("t", { s: column.smallint().backfill(40_000) })).toThrow(/smallint/u);

      // bigint range [-2^63, 2^63 - 1]
      expect(() => column.bigint().default(INT64_MIN)).not.toThrow();
      expect(() => column.bigint().default(INT64_MAX)).not.toThrow();
      expect(() => column.bigint().default(42)).not.toThrow();
      expect(() => column.bigint().default(INT64_MAX + 1n)).toThrow(/BIGINT/u);
      expect(() => column.bigint().default(INT64_MIN - 1n)).toThrow(/BIGINT/u);
      expect(() => column.bigint().default(Number.MAX_SAFE_INTEGER + 1)).toThrow(/BIGINT/u);
      expect(() => column.bigint().default(1.5)).toThrow(/BIGINT/u);
      expect(() => column.bigint().backfill(INT64_MAX + 1n)).toThrow(/BIGINT/u);

      // real 32-bit float range and autoIncrement refusal
      expect(() => column.real().default(0.1)).not.toThrow();
      expect(() => column.real().default(1e39)).toThrow(/REAL/u);
      expect(() => column.real().default(Number.NaN)).toThrow(/REAL/u);
      expect(() => column.real().unique().autoIncrement()).toThrow(/REAL/u);
      expect(() => table("t", { r: column.real().backfill(1e39) })).toThrow(/real/u);

      // bytea Uint8Array validation and defensive cloning
      const source = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
      const col = column.bytea().default(source);
      source[0] = 0x00;
      expect(col.nativeDefaultValue).toEqual(new Uint8Array([0xde, 0xad, 0xbe, 0xef]));
      expect(() => column.bytea().default("deadbeef" as unknown as Uint8Array)).toThrow(
        /Uint8Array/u,
      );
      expect(() => column.bytea().backfill([1, 2] as unknown as Uint8Array)).toThrow(/Uint8Array/u);

      // Standard Schema validator checks every new column type
      const validated = table("v", {
        s: column.smallint(),
        b: column.bigint(),
        bDef: column.bigint().default(9_007_199_254_740_993n),
        r: column.real(),
        raw: column.bytea(),
        rawDef: column.bytea().default(new Uint8Array([1, 2])),
      });
      const ok = validated["~standard"].validate({
        s: -32_768,
        b: INT64_MAX,
        r: 1.25,
        raw: new Uint8Array([0, 255]),
      });
      expect("value" in ok).toBe(true);
      const okSafeNum = validated["~standard"].validate({
        s: 32_767,
        b: 123,
        r: -0.5,
        raw: new Uint8Array([]),
      });
      expect("value" in okSafeNum).toBe(true);

      const bad = validated["~standard"].validate({
        s: 32_768,
        b: INT64_MAX + 1n,
        r: 1e39,
        raw: "not-bytes",
      });
      expect("issues" in bad).toBe(true);
      if ("issues" in bad) {
        expect(bad.issues.map((issue) => issue.path[0]).sort()).toEqual(["b", "r", "raw", "s"]);
      }
    });

    it("validates declarative index definitions in table() and schema()", () => {
      const cols = {
        id: column.integer().unique(),
        email: column.text(),
        score: column.smallint(),
      };
      expect(() => table("t", cols, { indexes: [{ name: "", columns: ["email"] }] })).toThrow(
        /Index name cannot be empty/u,
      );
      expect(() => table("t", cols, { indexes: [{ name: " bad ", columns: ["email"] }] })).toThrow(
        /whitespace/u,
      );
      expect(() => table("t", cols, { indexes: [{ name: "idx_empty", columns: [] }] })).toThrow(
        /at least one column/u,
      );
      expect(() =>
        table("t", cols, { indexes: [{ name: "idx_dup_col", columns: ["email", "email"] }] }),
      ).toThrow(/distinct/u);
      expect(() =>
        table("t", cols, {
          indexes: [{ name: "idx_missing", columns: ["nope" as "email"] }],
        }),
      ).toThrow(/unknown column/u);
      expect(() =>
        table("t", cols, {
          indexes: [
            { name: "idx_dup", columns: ["email"] },
            { name: "idx_dup", columns: ["score"] },
          ],
        }),
      ).toThrow(/Duplicate index/u);
      expect(() =>
        table("t", cols, {
          indexes: [
            {
              name: "idx_dir",
              columns: [{ column: "score", direction: "sideways" as "asc" }],
            },
          ],
        }),
      ).toThrow(/direction/u);
      expect(() =>
        table("t", cols, {
          indexes: [
            {
              name: "idx_nulls",
              columns: [{ column: "score", nulls: "middle" as "first" }],
            },
          ],
        }),
      ).toThrow(/nulls/u);

      // Schema-level duplicate index name across tables and collision with table names
      expect(() =>
        schema([
          table("a", cols, { indexes: [{ name: "shared_idx", columns: ["email"] }] }),
          table("b", cols, { indexes: [{ name: "shared_idx", columns: ["score"] }] }),
        ]),
      ).toThrow(/Duplicate name in schema: shared_idx/u);
      expect(() =>
        schema([
          table("a", cols, { indexes: [{ name: "b", columns: ["email"] }] }),
          table("b", cols),
        ]),
      ).toThrow(/Duplicate name in schema: b/u);
    });
  });

  describe("1.0 column types end-to-end (inserts, queries, defaults, backfills, PK/unique, catalog)", () => {
    it("executes smallint, bigint (>2^53, INT64_MIN/MAX), real, bytea, and aliases through MinnowDatabase.open", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const v1 = schema([
          table(
            "metrics",
            {
              id: column.bigint().unique(),
              bucket: column.smallint().default(-32_768),
              counter: column.bigint().default(9_007_199_254_740_993n),
              min_bound: column.bigint().default(INT64_MIN),
              max_bound: column.bigint().default(INT64_MAX),
              safe_big: column.bigint().default(42),
              ratio: column.real().default(0.1),
              ratio_opt: column.real().nullable(),
              raw_key: column.bytea(),
              raw_opt: column.bytea().nullable(),
              raw_def: column.bytea().default(new Uint8Array([0xde, 0xad, 0xbe, 0xef])),
              note: column.text(),
              total: column.double(),
              seen_at: column.timestamptz(),
            },
            {
              indexes: [
                { name: "idx_metrics_raw_key", columns: ["raw_key"], unique: true },
                {
                  name: "idx_metrics_bucket_counter",
                  columns: [
                    { column: "bucket", direction: "asc" },
                    { column: "counter", direction: "desc", nulls: "last" },
                  ],
                },
              ],
            },
          ),
          table("bytea_pk", {
            pk: column.bytea().unique(),
            tag: column.text(),
          }),
          table("smallint_pk", {
            pk: column.smallint().unique(),
            tag: column.text(),
          }),
        ]);

        const plan1 = await db.migrate(v1);
        expect(plan1.steps.map((step) => step.kind)).toEqual([
          "create-table",
          "create-index",
          "create-index",
          "create-table",
          "create-table",
        ]);

        // Inspect describeCatalog() for exact 1.0 sqlTypes
        const desc = await db.describeCatalog();
        const metricsDesc = desc.tables.find((t) => t.name === "metrics");
        expect(metricsDesc).toBeDefined();
        const typeByCol = Object.fromEntries(
          (metricsDesc?.columns ?? []).map((c) => [c.name, c.sqlType]),
        );
        expect(typeByCol).toEqual({
          id: "bigint",
          bucket: "smallint",
          counter: "bigint",
          min_bound: "bigint",
          max_bound: "bigint",
          safe_big: "bigint",
          ratio: "real",
          ratio_opt: "real",
          raw_key: "bytea",
          raw_opt: "bytea",
          raw_def: "bytea",
          note: "text",
          total: "double precision",
          seen_at: "timestamp with time zone",
        });
        expect(metricsDesc?.columns.find((c) => c.name === "raw_def")?.defaultSql).toBe(
          "'\\xdeadbeef'",
        );
        expect(metricsDesc?.columns.find((c) => c.name === "min_bound")?.defaultSql).toBe(
          "-9223372036854775808",
        );

        // Idempotent repeat migrate (including swapping aliases text/string, double/number, timestamptz/datetime)
        expect((await db.migrate(v1)).steps).toEqual([]);
        const swappedAliases = schema([
          table(
            "metrics",
            {
              id: column.bigint().unique(),
              bucket: column.smallint().default(-32_768),
              counter: column.bigint().default(9_007_199_254_740_993n),
              min_bound: column.bigint().default(INT64_MIN),
              max_bound: column.bigint().default(INT64_MAX),
              safe_big: column.bigint().default(42n),
              ratio: column.real().default(0.1),
              ratio_opt: column.real().nullable(),
              raw_key: column.bytea(),
              raw_opt: column.bytea().nullable(),
              raw_def: column.bytea().default(new Uint8Array([0xde, 0xad, 0xbe, 0xef])),
              note: column.string(),
              total: column.number(),
              seen_at: column.datetime(),
            },
            {
              indexes: [
                { name: "idx_metrics_raw_key", columns: ["raw_key"], unique: true },
                {
                  name: "idx_metrics_bucket_counter",
                  columns: [
                    { column: "bucket", direction: "asc" },
                    { column: "counter", direction: "desc", nulls: "last" },
                  ],
                },
              ],
            },
          ),
          table("bytea_pk", { pk: column.bytea().unique(), tag: column.string() }),
          table("smallint_pk", { pk: column.smallint().unique(), tag: column.string() }),
        ]);
        expect((await db.migrate(swappedAliases)).steps).toEqual([]);

        // Inserts exercising bigint defaults (>2^53, INT64_MIN, INT64_MAX, safe int), smallint, real, bytea
        const ts = new Date("2026-06-15T12:30:00.000Z");
        const bytes1 = new Uint8Array([0x00, 0x01, 0xfe, 0xff]);
        const bytes2 = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
        await db.execute(
          `INSERT INTO metrics (id, raw_key, raw_def, note, total, seen_at)
           VALUES ($1, $2, $3, $4, $5, $6)`,
          [9_007_199_254_740_995n, bytes1, bytes2, "first", 123.456, ts],
        );
        await db.execute(
          `INSERT INTO metrics (id, bucket, counter, min_bound, max_bound, safe_big, ratio, ratio_opt, raw_key, raw_opt, raw_def, note, total, seen_at)
           VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
          [
            INT64_MIN,
            32_767,
            INT64_MAX,
            -1n,
            1n,
            0n,
            1.5,
            0.25,
            bytes2,
            new Uint8Array([0xaa, 0xbb]),
            bytes1,
            "second",
            -0.5,
            ts,
          ],
        );

        const rows = (await db.query("SELECT * FROM metrics ORDER BY id ASC")).rows();
        expect(rows).toHaveLength(2);
        expect(rows[0]).toEqual({
          id: INT64_MIN,
          bucket: 32_767,
          counter: INT64_MAX,
          min_bound: -1n,
          max_bound: 1n,
          safe_big: 0n,
          ratio: 1.5,
          ratio_opt: 0.25,
          raw_key: bytes2,
          raw_opt: new Uint8Array([0xaa, 0xbb]),
          raw_def: bytes1,
          note: "second",
          total: -0.5,
          seen_at: "2026-06-15T12:30:00.000000Z",
        });
        expect(rows[1]).toEqual({
          id: 9_007_199_254_740_995n,
          bucket: -32_768,
          counter: 9_007_199_254_740_993n,
          min_bound: INT64_MIN,
          max_bound: INT64_MAX,
          safe_big: 42n,
          ratio: Math.fround(0.1),
          ratio_opt: null,
          raw_key: bytes1,
          raw_opt: null,
          raw_def: bytes2,
          note: "first",
          total: 123.456,
          seen_at: "2026-06-15T12:30:00.000000Z",
        });

        // PK / unique enforcement on bigint, bytea, smallint
        await expect(
          db.execute(
            `INSERT INTO metrics (id, raw_key, raw_def, note, total, seen_at)
             VALUES ($1, $2, $3, $4, $5, $6)`,
            [9_007_199_254_740_995n, new Uint8Array([9]), bytes2, "dup-pk", 1, ts],
          ),
        ).rejects.toMatchObject({ sqlState: "23505" });
        await expect(
          db.execute(
            `INSERT INTO metrics (id, raw_key, raw_def, note, total, seen_at)
             VALUES ($1, $2, $3, $4, $5, $6)`,
            [9_007_199_254_740_999n, bytes1, bytes2, "dup-uniq-idx", 1, ts],
          ),
        ).rejects.toMatchObject({ sqlState: "23505" });

        // bytea PK and smallint PK inserts + lookups + range enforcement
        await db.execute("INSERT INTO bytea_pk (pk, tag) VALUES ($1, 'a')", [bytes1]);
        await expect(
          db.execute("INSERT INTO bytea_pk (pk, tag) VALUES ($1, 'b')", [bytes1]),
        ).rejects.toMatchObject({ sqlState: "23505" });
        expect((await db.query("SELECT tag FROM bytea_pk WHERE pk = $1", [bytes1])).rows()).toEqual(
          [{ tag: "a" }],
        );

        await db.execute(
          "INSERT INTO smallint_pk (pk, tag) VALUES (-32768, 'min'), (32767, 'max')",
        );
        await expect(
          db.execute("INSERT INTO smallint_pk (pk, tag) VALUES (32768, 'overflow')"),
        ).rejects.toMatchObject({ sqlState: "22003" });

        // Evolve schema: add non-nullable smallint, bigint (>2^53), real (0.1), and bytea columns with backfills!
        let bigGenCalls = 0;
        let byteaGenCalls = 0;
        const v2 = schema([
          table(
            "metrics",
            {
              id: column.bigint().unique(),
              bucket: column.smallint().default(-32_768),
              counter: column.bigint().default(9_007_199_254_740_993n),
              min_bound: column.bigint().default(INT64_MIN),
              max_bound: column.bigint().default(INT64_MAX),
              safe_big: column.bigint().default(42n),
              ratio: column.real().default(0.1),
              ratio_opt: column.real().nullable(),
              raw_key: column.bytea(),
              raw_opt: column.bytea().nullable(),
              raw_def: column.bytea().default(new Uint8Array([0xde, 0xad, 0xbe, 0xef])),
              note: column.text(),
              total: column.double(),
              seen_at: column.timestamptz(),
              added_small: column.smallint().backfill(-123),
              added_big: column.bigint().backfill(() => {
                bigGenCalls += 1;
                return 9_007_199_254_740_997n;
              }),
              added_real: column.real().backfill(0.1),
              added_bytes: column.bytea().backfill(() => {
                byteaGenCalls += 1;
                return new Uint8Array([0xca, 0xfe, 0xba, 0xbe]);
              }),
            },
            {
              indexes: [
                { name: "idx_metrics_raw_key", columns: ["raw_key"], unique: true },
                {
                  name: "idx_metrics_bucket_counter",
                  columns: [
                    { column: "bucket", direction: "asc" },
                    { column: "counter", direction: "desc", nulls: "last" },
                  ],
                },
              ],
            },
          ),
          table("bytea_pk", { pk: column.bytea().unique(), tag: column.text() }),
          table("smallint_pk", { pk: column.smallint().unique(), tag: column.text() }),
        ]);

        const plan2 = await db.migrate(v2);
        expect(plan2.steps.map((s) => s.kind)).toEqual([
          "add-column",
          "add-column",
          "add-column",
          "add-column",
        ]);
        expect(bigGenCalls).toBe(1);
        expect(byteaGenCalls).toBe(1);

        // Pre-existing rows read exact backfilled values for all four new 1.0 types
        const backfilledRows = (
          await db.query(
            "SELECT id, added_small, added_big, added_real, added_bytes FROM metrics ORDER BY id ASC",
          )
        ).rows();
        expect(backfilledRows).toEqual([
          {
            id: INT64_MIN,
            added_small: -123,
            added_big: 9_007_199_254_740_997n,
            added_real: Math.fround(0.1),
            added_bytes: new Uint8Array([0xca, 0xfe, 0xba, 0xbe]),
          },
          {
            id: 9_007_199_254_740_995n,
            added_small: -123,
            added_big: 9_007_199_254_740_997n,
            added_real: Math.fround(0.1),
            added_bytes: new Uint8Array([0xca, 0xfe, 0xba, 0xbe]),
          },
        ]);

        // Re-migrating with literal matching backfills (including 0.1 real float32 rounding!) is idempotent
        const v2Literal = schema([
          table(
            "metrics",
            {
              id: column.bigint().unique(),
              bucket: column.smallint().default(-32_768),
              counter: column.bigint().default(9_007_199_254_740_993n),
              min_bound: column.bigint().default(INT64_MIN),
              max_bound: column.bigint().default(INT64_MAX),
              safe_big: column.bigint().default(42n),
              ratio: column.real().default(0.1),
              ratio_opt: column.real().nullable(),
              raw_key: column.bytea(),
              raw_opt: column.bytea().nullable(),
              raw_def: column.bytea().default(new Uint8Array([0xde, 0xad, 0xbe, 0xef])),
              note: column.text(),
              total: column.double(),
              seen_at: column.timestamptz(),
              added_small: column.smallint().backfill(-123),
              added_big: column.bigint().backfill(9_007_199_254_740_997n),
              added_real: column.real().backfill(0.1),
              added_bytes: column.bytea().backfill(new Uint8Array([0xca, 0xfe, 0xba, 0xbe])),
            },
            {
              indexes: [
                { name: "idx_metrics_raw_key", columns: ["raw_key"], unique: true },
                {
                  name: "idx_metrics_bucket_counter",
                  columns: [
                    { column: "bucket", direction: "asc" },
                    { column: "counter", direction: "desc", nulls: "last" },
                  ],
                },
              ],
            },
          ),
          table("bytea_pk", { pk: column.bytea().unique(), tag: column.text() }),
          table("smallint_pk", { pk: column.smallint().unique(), tag: column.text() }),
        ]);
        expect((await db.migrate(v2Literal)).steps).toEqual([]);

        // Column type/width narrowing or widening changes are refused
        await expect(
          db.migrate(
            schema([table("smallint_pk", { pk: column.integer().unique(), tag: column.text() })]),
          ),
        ).rejects.toThrow(/Column domains cannot change/u);
        await expect(
          db.migrate(
            schema([table("bytea_pk", { pk: column.text().unique(), tag: column.text() })]),
          ),
        ).rejects.toThrow(/Column domains cannot change/u);
      } finally {
        await db.close();
      }
    });
  });

  describe("array columns", () => {
    // PostgreSQL "Data Types": names in any case, and each type's other names. TEXT, VARCHAR and
    // CHAR are apart there; a schema's `column.text()` takes each of them, so an array's does too.
    const FAMILIES = [
      ["boolean", "bool"],
      ["smallint", "int2"],
      ["integer", "int", "int4"],
      ["bigint", "int8"],
      ["real", "float4"],
      ["double precision", "float8"],
      ["numeric", "decimal"],
      ["text", "varchar", "char"],
      ["date"],
      ["time"],
      ["timestamp"],
      ["timestamptz"],
      ["interval"],
      ["uuid"],
      ["json"],
      ["jsonb"],
    ];
    /** SQL refuses arrays of these (0A000); a schema may still name them. */
    const NOT_IN_SQL = new Set(["char", "json", "jsonb"]);
    it("adopts an array that SQL made under any name of its element type, and no other type", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const declared = (name: string, element: string) =>
          schema([
            table(name, { id: column.integer().unique(), v: column.array(element).nullable() }),
          ]);
        for (const [at, family] of FAMILIES.entries()) {
          const inSql = family.filter((name) => !NOT_IN_SQL.has(name));
          for (const [nth, sql] of inSql.flatMap((name) => [name, name.toUpperCase()]).entries()) {
            const name = `t${String(at)}_${String(nth)}`;
            await db.execute(`CREATE TABLE ${name}(id INTEGER PRIMARY KEY, v ${sql}[])`);
            for (const element of family.flatMap((other) => [other, other.toUpperCase()]))
              expect(
                (await db.migrate(declared(name, element))).steps,
                `${sql}, ${element}`,
              ).toEqual([]);
            const others = FAMILIES.filter((_, other) => other !== at).map(
              ([first]) => first ?? "",
            );
            for (const element of [...others, "integer[]"])
              await expect(
                db.migrate(declared(name, element)),
                `${sql}, ${element}`,
              ).rejects.toThrow(/Column domains cannot change/u);
          }
        }
      } finally {
        await db.close();
      }
    });
  });

  describe("declarative secondary indexes lifecycle", () => {
    it("creates, enforces uniqueness, preserves descending/nulls ordering, stays idempotent, and gates drops behind allowDestructive", async () => {
      const disk = new SimDisk();
      const openDb = () => MinnowDatabase.open({ backend: new SimBackend(disk) });

      let db = await openDb();
      try {
        // Also create an unmanaged SQL table with its own SQL index to confirm unmanaged indexes stay untouched
        await db.execute("CREATE TABLE legacy_sql (id INT PRIMARY KEY, v TEXT)");
        await db.execute("CREATE INDEX idx_legacy_sql_v ON legacy_sql (v)");

        const v1 = schema([
          table(
            "leaderboard",
            {
              id: column.integer().unique(),
              handle: column.text(),
              score: column.smallint().nullable(),
              region: column.text(),
            },
            {
              indexes: [
                { name: "idx_lb_handle_uniq", columns: ["handle"], unique: true },
                {
                  name: "idx_lb_region_score_desc",
                  columns: ["region", { column: "score", direction: "desc", nulls: "last" }],
                },
              ],
            },
          ),
        ]);

        const plan1 = await db.migrate(v1);
        expect(plan1.steps.map((s) => s.kind)).toEqual([
          "create-table",
          "create-index",
          "create-index",
        ]);
        expect((await db.migrate(v1)).steps).toEqual([]);

        const desc1 = await db.describeCatalog();
        const lbDesc = desc1.tables.find((t) => t.name === "leaderboard");
        expect(lbDesc?.indexes.filter((i) => i.role === "secondary")).toEqual([
          expect.objectContaining({
            name: "idx_lb_handle_uniq",
            unique: true,
            directions: ["asc"],
            state: "ready",
          }),
          expect.objectContaining({
            name: "idx_lb_region_score_desc",
            unique: false,
            directions: ["asc", "desc"],
            state: "ready",
          }),
        ]);

        // Seed rows and verify unique index enforcement and DESC NULLS LAST ordering
        await db.execute(
          `INSERT INTO leaderboard (id, handle, score, region) VALUES
           (1, 'ada', 100, 'us'),
           (2, 'grace', NULL, 'us'),
           (3, 'linus', 250, 'us'),
           (4, 'barbara', 175, 'eu')`,
        );
        await expect(
          db.execute(
            "INSERT INTO leaderboard (id, handle, score, region) VALUES (5, 'ada', 50, 'eu')",
          ),
        ).rejects.toMatchObject({ sqlState: "23505" });

        expect(
          (
            await db.query(
              "SELECT handle, score FROM leaderboard WHERE region = 'us' ORDER BY score DESC NULLS LAST",
            )
          ).rows(),
        ).toEqual([
          { handle: "linus", score: 250 },
          { handle: "ada", score: 100 },
          { handle: "grace", score: null },
        ]);

        // Reopen durable SimBackend and confirm idempotency survives recovery
        await db.close();
        db = await openDb();
        expect((await db.migrate(v1)).steps).toEqual([]);

        // Dropping an index from a managed table requires allowDestructive: true
        const v2Dropped = schema([
          table(
            "leaderboard",
            {
              id: column.integer().unique(),
              handle: column.text(),
              score: column.smallint().nullable(),
              region: column.text(),
            },
            {
              indexes: [{ name: "idx_lb_handle_uniq", columns: ["handle"], unique: true }],
            },
          ),
        ]);
        await expect(db.migrate(v2Dropped)).rejects.toMatchObject({ sqlState: "0A000" });

        const plan2 = await db.migrate(v2Dropped, { allowDestructive: true });
        expect(plan2.steps.map((s) => s.kind)).toEqual(["drop-index"]);
        expect((await db.migrate(v2Dropped)).steps).toEqual([]);
        const desc2 = await db.describeCatalog();
        expect(
          desc2.tables
            .find((t) => t.name === "leaderboard")
            ?.indexes.filter((i) => i.role === "secondary")
            .map((i) => i.name),
        ).toEqual(["idx_lb_handle_uniq"]);

        // Changing an existing index's direction/uniqueness drops + recreates under allowDestructive
        const v3Changed = schema([
          table(
            "leaderboard",
            {
              id: column.integer().unique(),
              handle: column.text(),
              score: column.smallint().nullable(),
              region: column.text(),
            },
            {
              indexes: [
                {
                  name: "idx_lb_handle_uniq",
                  columns: [{ column: "handle", direction: "desc" }],
                  unique: false,
                },
              ],
            },
          ),
        ]);
        await expect(db.migrate(v3Changed)).rejects.toMatchObject({ sqlState: "0A000" });
        const plan3 = await db.migrate(v3Changed, { allowDestructive: true });
        expect(plan3.steps.map((s) => s.kind)).toEqual(["drop-index", "create-index"]);
        // Uniqueness is now relaxed, so duplicate handle succeeds
        await db.execute(
          "INSERT INTO leaderboard (id, handle, score, region) VALUES (5, 'ada', 50, 'eu')",
        );

        // Migrating an unmanaged SQL table creates missing declared indexes without dropping pre-existing SQL ones
        const unmanagedMigrate = schema([
          table(
            "legacy_sql",
            { id: column.integer().unique(), v: column.text().nullable() },
            {
              indexes: [
                { name: "idx_legacy_extra", columns: [{ column: "v", direction: "desc" }] },
              ],
            },
          ),
        ]);
        const planUnmanaged = await db.migrate(unmanagedMigrate);
        expect(planUnmanaged.steps.map((s) => s.kind)).toEqual(["create-index"]);
        expect((await db.migrate(unmanagedMigrate)).steps).toEqual([]);
        const legacyIndexes = (await db.describeCatalog()).tables
          .find((t) => t.name === "legacy_sql")
          ?.indexes.filter((i) => i.role === "secondary")
          .map((i) => i.name)
          .sort();
        expect(legacyIndexes).toEqual(["idx_legacy_extra", "idx_legacy_sql_v"]);
      } finally {
        await db.close();
      }
    });
  });

  describe("worker-wire migrate() vs in-process migrate() full parity", () => {
    it("produces identical describeCatalog() and catalog() across smallint, bigint, real, bytea, defaults, backfills, indexes, views, and $minnowLiteralRef", async () => {
      const stamp = new Date("2026-07-08T09:10:11.123Z");
      const rawDefault = new Uint8Array([0x00, 0xde, 0xad, 0xbe, 0xef, 0xff]);
      const rawBackfill = new Uint8Array([0x10, 0x20, 0x30, 0x40]);
      const buildV1 = () =>
        schema(
          [
            table(
              "assets",
              {
                id: column.bigint().unique(),
                shard: column.smallint().default(7),
                big_def: column.bigint().default(9_007_199_254_740_993n),
                big_min: column.bigint().default(INT64_MIN),
                weight: column.real().default(0.25),
                digest: column.bytea().default(rawDefault),
                $minnowLiteralRef: column.bigint().default(INT64_MAX),
                title: column.text(),
                price: column.double(),
                updated_at: column.timestamptz().default(stamp),
              },
              {
                checks: [{ name: "chk_shard_pos", sql: "shard > 0" }],
                indexes: [
                  { name: "idx_assets_digest_uniq", columns: ["digest"], unique: true },
                  {
                    name: "idx_assets_shard_weight",
                    columns: [
                      { column: "shard", direction: "asc" },
                      { column: "weight", direction: "desc", nulls: "last" },
                    ],
                  },
                ],
              },
            ),
          ],
          {
            views: [
              view("asset_heads", {
                sql: "SELECT id, shard, weight, title FROM assets",
                columns: {
                  id: column.bigint(),
                  shard: column.smallint(),
                  weight: column.real(),
                  title: column.text(),
                },
              }),
            ],
          },
        );

      const buildV2 = () =>
        schema(
          [
            table(
              "assets",
              {
                id: column.bigint().unique(),
                shard: column.smallint().default(7),
                big_def: column.bigint().default(9_007_199_254_740_993n),
                big_min: column.bigint().default(INT64_MIN),
                weight: column.real().default(0.25),
                digest: column.bytea().default(rawDefault),
                $minnowLiteralRef: column.bigint().default(INT64_MAX),
                title: column.text(),
                price: column.double(),
                updated_at: column.timestamptz().default(stamp),
                revision: column.bigint().backfill(() => 9_007_199_254_741_001n),
                checksum: column.bytea().backfill(() => rawBackfill),
                delta: column.real().backfill(0.1),
                rank: column.smallint().backfill(-42),
              },
              {
                checks: [{ name: "chk_shard_pos", sql: "shard > 0" }],
                indexes: [
                  { name: "idx_assets_digest_uniq", columns: ["digest"], unique: true },
                  {
                    name: "idx_assets_shard_weight",
                    columns: [
                      { column: "shard", direction: "asc" },
                      { column: "weight", direction: "desc", nulls: "last" },
                    ],
                  },
                  {
                    name: "idx_assets_revision_desc",
                    columns: [{ column: "revision", direction: "desc", nulls: "first" }],
                  },
                ],
              },
            ),
          ],
          {
            views: [
              view("asset_heads", {
                sql: "SELECT id, shard, weight, title FROM assets",
                columns: {
                  id: column.bigint(),
                  shard: column.smallint(),
                  weight: column.real(),
                  title: column.text(),
                },
              }),
            ],
          },
        );

      // Verify schema-wire structured-clone roundtrip independently
      const roundTripped = deserializeSchema(serializeSchema(buildV2()));
      expect(roundTripped.tables[0]?.indexes).toEqual(buildV2().tables[0]?.indexes);
      expect(roundTripped.tables[0]?.columns.big_def?.nativeDefaultValue).toBe(
        9_007_199_254_740_993n,
      );
      expect(roundTripped.tables[0]?.columns.digest?.nativeDefaultValue).toEqual(rawDefault);
      expect(roundTripped.tables[0]?.columns.revision?.nativeBackfillValue).toBe(
        9_007_199_254_741_001n,
      );
      expect(roundTripped.tables[0]?.columns.checksum?.nativeBackfillValue).toEqual(rawBackfill);

      const directOwner = await openOwner({ backend: new MemoryBackend() });
      const wireOwner = await openOwner({ backend: new MemoryBackend() });
      try {
        const directConn = await connectClient(directOwner);
        const wireConn = await connectClient(wireOwner);
        try {
          const directPlan1 = await (directOwner.engine as CatalogOwnerEngine).migrate(buildV1());
          const wirePlan1 = await wireConn.client.migrate(buildV1());
          expect(wirePlan1.steps.map((s) => s.kind)).toEqual(directPlan1.steps.map((s) => s.kind));
          expect(await wireConn.client.describeCatalog()).toEqual(
            await directConn.client.describeCatalog(),
          );
          expect(await wireConn.client.catalog()).toEqual(await directConn.client.catalog());

          // Insert a row on both engines before v2 backfill migration (omitting shard, big_def, big_min, weight, $minnowLiteralRef so their defaults evaluate!)
          const insertSql = `INSERT INTO assets (id, digest, title, price, updated_at) VALUES ($1, $2, 'alpha', 9.99, $3)`;
          await directConn.client.execute(insertSql, [9_007_199_254_740_999n, rawDefault, stamp]);
          await wireConn.client.execute(insertSql, [9_007_199_254_740_999n, rawDefault, stamp]);

          const directPlan2 = await (directOwner.engine as CatalogOwnerEngine).migrate(buildV2());
          const wirePlan2 = await wireConn.client.migrate(buildV2());
          expect(wirePlan2.steps.map((s) => s.kind)).toEqual(directPlan2.steps.map((s) => s.kind));
          expect(await wireConn.client.describeCatalog()).toEqual(
            await directConn.client.describeCatalog(),
          );
          expect(await wireConn.client.catalog()).toEqual(await directConn.client.catalog());

          // Repeat migrate across wire is a no-op (steps: [])
          expect((await wireConn.client.migrate(buildV2())).steps).toEqual([]);

          // Read back identical rows including $minnowLiteralRef, bigint/bytea/real/smallint defaults & backfills
          const selectSql = `SELECT id, shard, big_def, big_min, weight, digest, "$minnowLiteralRef", revision, checksum, delta, rank FROM assets`;
          const directRows = (await directConn.client.query(selectSql)).rows();
          const wireRows = (await wireConn.client.query(selectSql)).rows();
          expect(wireRows).toEqual(directRows);
          expect(wireRows).toEqual([
            {
              id: 9_007_199_254_740_999n,
              shard: 7,
              big_def: 9_007_199_254_740_993n,
              big_min: INT64_MIN,
              weight: 0.25,
              digest: rawDefault,
              $minnowLiteralRef: INT64_MAX,
              revision: 9_007_199_254_741_001n,
              checksum: rawBackfill,
              delta: Math.fround(0.1),
              rank: -42,
            },
          ]);

          // View query over bigint/smallint/real/text columns returns identical typed rows
          expect((await wireConn.client.query("SELECT * FROM asset_heads")).rows()).toEqual([
            {
              id: 9_007_199_254_740_999n,
              shard: 7,
              weight: 0.25,
              title: "alpha",
            },
          ]);

          // Batch client.insert() with bigint > 2^53, smallint, real, and Uint8Array bytea on both engines
          const batchBytes = new Uint8Array([0x01, 0x02, 0x03, 0x04]);
          const batchRow = {
            id: 9_007_199_254_741_050n,
            shard: 12,
            big_def: -9_007_199_254_740_999n,
            big_min: INT64_MAX,
            weight: 3.5,
            digest: batchBytes,
            $minnowLiteralRef: 0n,
            title: "batch",
            price: 42.5,
            updated_at: stamp,
            revision: 123n,
            checksum: rawBackfill,
            delta: 0.5,
            rank: 1,
          };
          await directConn.client.insert("assets", [batchRow]);
          await wireConn.client.insert("assets", [batchRow]);
          expect(
            (
              await wireConn.client.query(
                "SELECT id, shard, big_def, digest FROM assets WHERE id = $1",
                [9_007_199_254_741_050n],
              )
            ).rows(),
          ).toEqual([
            {
              id: 9_007_199_254_741_050n,
              shard: 12,
              big_def: -9_007_199_254_740_999n,
              digest: batchBytes,
            },
          ]);

          // Alter bigint & bytea defaults across wire and confirm idempotency + catalog parity
          const buildV3 = () =>
            schema(
              [
                table(
                  "assets",
                  {
                    id: column.bigint().unique(),
                    shard: column.smallint().default(7),
                    big_def: column.bigint().default(INT64_MAX),
                    big_min: column.bigint(),
                    weight: column.real().default(0.25),
                    digest: column.bytea().default(new Uint8Array([0xaa, 0xbb])),
                    $minnowLiteralRef: column.bigint().default(INT64_MAX),
                    title: column.text(),
                    price: column.double(),
                    updated_at: column.timestamptz().default(stamp),
                    revision: column.bigint().backfill(9_007_199_254_741_001n),
                    checksum: column.bytea().backfill(rawBackfill),
                    delta: column.real().backfill(0.1),
                    rank: column.smallint().backfill(-42),
                  },
                  {
                    checks: [{ name: "chk_shard_pos", sql: "shard > 0" }],
                    indexes: [
                      { name: "idx_assets_digest_uniq", columns: ["digest"], unique: true },
                      {
                        name: "idx_assets_shard_weight",
                        columns: [
                          { column: "shard", direction: "asc" },
                          { column: "weight", direction: "desc", nulls: "last" },
                        ],
                      },
                      {
                        name: "idx_assets_revision_desc",
                        columns: [{ column: "revision", direction: "desc", nulls: "first" }],
                      },
                    ],
                  },
                ),
              ],
              {
                views: [
                  view("asset_heads", {
                    sql: "SELECT id, shard, weight, title FROM assets",
                    columns: {
                      id: column.bigint(),
                      shard: column.smallint(),
                      weight: column.real(),
                      title: column.text(),
                    },
                  }),
                ],
              },
            );
          const directPlan3 = await (directOwner.engine as CatalogOwnerEngine).migrate(buildV3());
          const wirePlan3 = await wireConn.client.migrate(buildV3());
          expect(wirePlan3.steps.map((s) => s.kind)).toEqual(directPlan3.steps.map((s) => s.kind));
          expect(wirePlan3.steps.map((s) => s.kind)).toEqual([
            "alter-default",
            "alter-default",
            "alter-default",
          ]);
          expect((await wireConn.client.migrate(buildV3())).steps).toEqual([]);
          expect(await wireConn.client.describeCatalog()).toEqual(
            await directConn.client.describeCatalog(),
          );
        } finally {
          await directConn.close();
          await wireConn.close();
        }
      } finally {
        await directOwner.close();
        await wireOwner.close();
        expect(directOwner.governor.usedBytes).toBe(0);
        expect(wireOwner.governor.usedBytes).toBe(0);
      }
    });

    it("supports autoIncrement on bigint and smallint unique keys", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const def = schema([
          table("big_seq", {
            id: column.bigint().unique().autoIncrement(),
            label: column.text(),
          }),
          table("small_seq", {
            id: column.smallint().unique().autoIncrement(),
            label: column.text(),
          }),
        ]);
        await db.migrate(def);
        expect((await db.migrate(def)).steps).toEqual([]);
        const desc = await db.describeCatalog();
        const bigCol = desc.tables
          .find((t) => t.name === "big_seq")
          ?.columns.find((c) => c.name === "id");
        const smallCol = desc.tables
          .find((t) => t.name === "small_seq")
          ?.columns.find((c) => c.name === "id");
        expect(bigCol).toMatchObject({
          sqlType: "bigint",
          autoIncrement: true,
          identity: { always: false },
        });
        expect(smallCol).toMatchObject({
          sqlType: "smallint",
          autoIncrement: true,
          identity: { always: false },
        });
        expect(desc.sequences).toHaveLength(2);

        // Explicit inserts on bigint/smallint autoIncrement keys work and return exact types
        await db.execute("INSERT INTO big_seq (id, label) VALUES ($1, 'a'), ($2, 'b')", [
          9_007_199_254_740_993n,
          9_007_199_254_740_994n,
        ]);
        await db.execute("INSERT INTO small_seq (id, label) VALUES (1, 'x'), (2, 'y')");
        expect((await db.query("SELECT id, label FROM big_seq ORDER BY id")).rows()).toEqual([
          { id: 9_007_199_254_740_993n, label: "a" },
          { id: 9_007_199_254_740_994n, label: "b" },
        ]);
        expect((await db.query("SELECT id, label FROM small_seq ORDER BY id")).rows()).toEqual([
          { id: 1, label: "x" },
          { id: 2, label: "y" },
        ]);
      } finally {
        await db.close();
      }
    });

    it("evaluates bytea .default() on omitted INSERT, explicit DEFAULT, and ALTER TABLE ADD COLUMN", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const def1 = schema([
          table("blobs", {
            id: column.integer().unique(),
            raw: column.bytea().default(Uint8Array.of(0xde, 0xad)),
          }),
        ]);
        await db.migrate(def1);
        await db.execute("INSERT INTO blobs (id) VALUES (1)");
        await db.execute("INSERT INTO blobs (id, raw) VALUES (2, DEFAULT)");
        await db.execute("INSERT INTO blobs (id, raw) VALUES (3, $1)", [Uint8Array.of(0xca, 0xfe)]);

        const def2 = schema([
          table("blobs", {
            id: column.integer().unique(),
            raw: column.bytea().default(Uint8Array.of(0xde, 0xad)),
            tag: column
              .bytea()
              .default(Uint8Array.of(0xbe, 0xef))
              .backfill(Uint8Array.of(0x01, 0x02)),
          }),
        ]);
        await db.migrate(def2);
        expect((await db.migrate(def2)).steps).toEqual([]);
        await db.execute("INSERT INTO blobs (id) VALUES (4)");

        expect((await db.query("SELECT id, raw, tag FROM blobs ORDER BY id")).rows()).toEqual([
          { id: 1, raw: Uint8Array.of(0xde, 0xad), tag: Uint8Array.of(0x01, 0x02) },
          { id: 2, raw: Uint8Array.of(0xde, 0xad), tag: Uint8Array.of(0x01, 0x02) },
          { id: 3, raw: Uint8Array.of(0xca, 0xfe), tag: Uint8Array.of(0x01, 0x02) },
          { id: 4, raw: Uint8Array.of(0xde, 0xad), tag: Uint8Array.of(0xbe, 0xef) },
        ]);
      } finally {
        await db.close();
      }
    });

    it("preserves unmanaged SQL indexes on managed tables across repeat migrate() and allowDestructive drops", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const v1 = schema([
          table(
            "items",
            {
              id: column.integer().unique(),
              v: column.integer(),
              extra: column.text().nullable(),
            },
            {
              indexes: [{ name: "idx_items_managed", columns: ["v"] }],
            },
          ),
        ]);
        await db.migrate(v1);
        await db.execute("CREATE INDEX idx_items_user_sql ON items (v)");

        // Repeat migrate() with unchanged schema must be a true no-op (never drop or throw 0A000)
        expect((await db.migrate(v1)).steps).toEqual([]);

        // Dropping an unrelated column with allowDestructive: true must NOT drop the user SQL index
        const v2 = schema([
          table(
            "items",
            {
              id: column.integer().unique(),
              v: column.integer(),
            },
            {
              indexes: [{ name: "idx_items_managed", columns: ["v"] }],
            },
          ),
        ]);
        const plan2 = await db.migrate(v2, { allowDestructive: true });
        expect(plan2.steps.map((s) => s.kind)).toEqual(["drop-column"]);
        const indexNames = (await db.describeCatalog()).tables
          .find((t) => t.name === "items")
          ?.indexes.filter((i) => i.role === "secondary")
          .map((i) => i.name)
          .sort();
        expect(indexNames).toEqual(["idx_items_managed", "idx_items_user_sql"]);

        // Declaring an index with the same name as an unmanaged SQL index but different shape refuses with 0A000
        const vConflict = schema([
          table(
            "items",
            { id: column.integer().unique(), v: column.integer() },
            {
              indexes: [
                { name: "idx_items_managed", columns: ["v"] },
                { name: "idx_items_user_sql", columns: [{ column: "v", direction: "desc" }] },
              ],
            },
          ),
        ]);
        await expect(db.migrate(vConflict, { allowDestructive: true })).rejects.toMatchObject({
          sqlState: "0A000",
        });
      } finally {
        await db.close();
      }
    });

    it("persists and diffs index nulls ordering and rebuilds invalid managed indexes", async () => {
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const v1 = schema([
          table(
            "scores",
            { id: column.integer().unique(), val: column.integer().nullable() },
            {
              indexes: [
                {
                  name: "idx_scores_val",
                  columns: [{ column: "val", direction: "desc", nulls: "last" }],
                },
              ],
            },
          ),
        ]);
        await db.migrate(v1);
        expect((await db.migrate(v1)).steps).toEqual([]);

        // Switching nulls: "last" -> "first" must be detected and planned as drop + create
        const v2 = schema([
          table(
            "scores",
            { id: column.integer().unique(), val: column.integer().nullable() },
            {
              indexes: [
                {
                  name: "idx_scores_val",
                  columns: [{ column: "val", direction: "desc", nulls: "first" }],
                },
              ],
            },
          ),
        ]);
        await expect(db.migrate(v2)).rejects.toMatchObject({ sqlState: "0A000" });
        const plan2 = await db.migrate(v2, { allowDestructive: true });
        expect(plan2.steps.map((s) => s.kind)).toEqual(["drop-index", "create-index"]);
        expect((await db.migrate(v2)).steps).toEqual([]);

        // Planner marks drop-index as destructive and plans rebuild of an invalid managed index
        expect(
          isDestructiveStep({
            kind: "drop-index",
            tableName: "scores",
            indexName: "idx_scores_val",
          }),
        ).toBe(true);
        const invalidPlan = planMigration(
          {
            tables: [
              {
                name: "scores",
                managed: true,
                uniqueKeyColumnId: "1",
                primaryKeyColumnIds: ["1"],
                columns: [
                  {
                    id: "1",
                    name: "id",
                    type: "number",
                    integer: true,
                    nullable: false,
                    isAutoIncrementing: false,
                  },
                  {
                    id: "2",
                    name: "val",
                    type: "number",
                    integer: true,
                    nullable: true,
                    isAutoIncrementing: false,
                  },
                ],
                checks: [],
                foreignKeys: [],
                triggers: [],
                indexes: [
                  {
                    name: "idx_scores_val",
                    unique: false,
                    state: "invalid",
                    managed: true,
                    columns: [{ name: "val", direction: "desc", nulls: "first" }],
                  } as unknown as NonNullable<
                    Parameters<typeof planMigration>[0]["tables"][number]["indexes"]
                  >[number],
                ],
              },
            ],
            views: [],
          },
          v2,
          { [planNativeSchema]: nativeMigrationHooks } as PlanMigrationOptions &
            NativeBackfillOptions,
        );
        expect(invalidPlan.steps.map((s) => s.kind)).toEqual(["drop-index", "create-index"]);
      } finally {
        await db.close();
      }
    });

    it("refuses 1.0 builders and declarative indexes cleanly in 0.x migrate() and polishes validation", async () => {
      const legacy = new LegacyMinnowDatabase(new MemoryBlockStore());
      try {
        await expect(
          legacy.migrate(schema([table("t_big", { id: column.bigint().unique() })])),
        ).rejects.toThrow(/requires MinnowDB 1\.0/);
        await expect(
          legacy.migrate(
            schema([
              table(
                "t_idx",
                { id: column.integer().unique(), v: column.string() },
                { indexes: [{ name: "idx_v", columns: ["v"] }] },
              ),
            ]),
          ),
        ).rejects.toThrow(/requires? MinnowDB 1\.0/);
      } finally {
        await legacy.close();
      }

      // ~standard.validate clones Uint8Array defensively and avoids "Value value" wording
      const rawTable = table("raw_t", {
        id: column.integer().unique(),
        raw: column.bytea(),
      });
      const src = Uint8Array.of(1, 2, 3);
      const ok = rawTable["~standard"].validate({ id: 1, raw: src });
      expect("value" in ok && ok.value.raw).toEqual(Uint8Array.of(1, 2, 3));
      expect("value" in ok && ok.value.raw !== src).toBe(true);
      const bad = rawTable["~standard"].validate({ id: 1, raw: "not-bytes" });
      expect("issues" in bad && bad.issues[0]?.message).toContain("Value must be a Uint8Array");
      expect("issues" in bad && bad.issues[0]?.message).not.toContain("Value value");

      // Declaring column.integer() over an existing SQL BIGINT gives a clear type mismatch message
      const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await db.execute("CREATE TABLE sql_big (id INTEGER PRIMARY KEY, n BIGINT NOT NULL)");
        await expect(
          db.migrate(
            schema([table("sql_big", { id: column.integer().unique(), n: column.integer() })]),
          ),
        ).rejects.toThrow(/existing bigint, schema says integer/);
      } finally {
        await db.close();
      }
    });
  });
});
