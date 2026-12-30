/**
 * TIMESTAMP (without time zone) beside TIMESTAMPTZ in 1.0: both hold UTC instants and compare,
 * sort, and do arithmetic alike, while their SQL text and JSON text follow PostgreSQL in a UTC
 * session (`2024-01-02 10:00:00` vs `2024-01-02 10:00:00+00`, and `"2024-01-02T10:00:00"` vs
 * `"2024-01-02T10:00:00+00:00"`). Authority: PostgreSQL UTC session semantics & docs/schema/index.mdx.
 */
import { describe, expect, expectTypeOf, it } from "vitest";
import { column, schema, table, view, type InferRow } from "../../engine/schema.js";
import { deserializeSchema, serializeSchema } from "../../engine/schema-wire.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const LOCAL = "2024-01-02 10:00:00";
const ZONED = "2024-01-02 10:00:00+00";

async function stamped(): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.execute(
    "CREATE TABLE t (id INTEGER PRIMARY KEY, a TIMESTAMP, b TIMESTAMPTZ, note TEXT)",
  );
  await database.execute(
    "INSERT INTO t VALUES (1, '2024-01-02 10:00:00', '2024-01-02 10:00:00', 'x'), (2, '2024-03-04 05:06:07.5', NULL, 'y')",
  );
  return database;
}

async function kinds(database: MinnowDatabase, name: string): Promise<unknown> {
  const catalog = await database.describeCatalog();
  const tableRecord = catalog.tables.find((candidate) => candidate.name === name);
  if (tableRecord !== undefined) {
    return tableRecord.columns.map((entry) => [
      entry.name,
      entry.sqlType === "timestamp without time zone",
    ]);
  }
  const viewRecord = catalog.views.find((candidate) => candidate.name === name);
  return viewRecord?.columns.map((entry) => [
    entry.name,
    entry.sqlType === "timestamp without time zone",
  ]);
}

describe("TIMESTAMP vs TIMESTAMPTZ in 1.0", () => {
  it("records TIMESTAMP spellings as without time zone and TIMESTAMPTZ spellings as instants", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute(
        "CREATE TABLE spellings (plain TIMESTAMP, precise TIMESTAMP(6), spelled TIMESTAMP WITHOUT TIME ZONE, precise_spelled TIMESTAMP(6) WITHOUT TIME ZONE, legacy DATETIME, zoned TIMESTAMPTZ, zoned_precise TIMESTAMPTZ(6), zoned_spelled TIMESTAMP WITH TIME ZONE, zoned_precise_spelled TIMESTAMP(6) WITH TIME ZONE, stamps TIMESTAMP[])",
      );
      expect(await kinds(database, "spellings")).toEqual([
        ["plain", true],
        ["precise", true],
        ["spelled", true],
        ["precise_spelled", true],
        ["legacy", true],
        ["zoned", false],
        ["zoned_precise", false],
        ["zoned_spelled", false],
        ["zoned_precise_spelled", false],
        ["stamps", false],
      ]);
      // 1.0 supports microsecond precision (6) and refuses non-6 precision explicitly rather than silently truncating.
      await expect(database.execute("CREATE TABLE bad_prec (a TIMESTAMP(3))")).rejects.toThrow(
        /TIMESTAMP precision other than 6 is not supported/,
      );
    } finally {
      await database.close();
    }
  });

  it("carries the kind through ADD COLUMN, CREATE TABLE AS, views, and migrate()", async () => {
    const database = await stamped();
    try {
      await database.execute("ALTER TABLE t ADD COLUMN c TIMESTAMP");
      await database.execute("ALTER TABLE t ADD COLUMN d TIMESTAMPTZ");
      expect(await kinds(database, "t")).toEqual([
        ["id", false],
        ["a", true],
        ["b", false],
        ["note", false],
        ["c", true],
        ["d", false],
      ]);
      await database.execute(
        "CREATE TABLE copied AS SELECT a, b, CAST(b AS TIMESTAMP) AS cast_local, TIMESTAMP '2024-01-01' AS literal, a + INTERVAL '1 hour' AS later, COALESCE(a, b) AS common FROM t",
      );
      expect(await kinds(database, "copied")).toEqual([
        ["a", true],
        ["b", false],
        ["cast_local", true],
        ["literal", true],
        ["later", true],
        ["common", false],
      ]);
      expect(
        (await database.query("SELECT a::text AS a, b::text AS b FROM copied")).rows(),
      ).toEqual([
        { a: LOCAL, b: ZONED },
        { a: "2024-03-04 05:06:07.5", b: null },
      ]);
      await database.execute("CREATE VIEW v AS SELECT id, a, b FROM t");
      expect(await kinds(database, "v")).toEqual([
        ["id", false],
        ["a", true],
        ["b", false],
      ]);
      const apiTable = table("api", {
        local_at: column.timestamp().nullable(),
        zoned_at: column.datetime().nullable(),
      });
      await database.migrate(schema([apiTable]));
      expect(await kinds(database, "api")).toEqual([
        ["local_at", true],
        ["zoned_at", false],
      ]);
    } finally {
      await database.close();
    }
  });

  it("reads a CAST target's zone after its precision", async () => {
    const database = await stamped();
    try {
      expect(
        (
          await database.query(
            "SELECT CAST(b AS TIMESTAMP(6) WITH TIME ZONE)::text AS zoned, CAST(b AS TIMESTAMP(6))::text AS local, CAST(b AS DATETIME)::text AS legacy FROM t WHERE id = 1",
          )
        ).rows(),
      ).toEqual([{ zoned: ZONED, local: LOCAL, legacy: LOCAL }]);
    } finally {
      await database.close();
    }
  });

  it("drops the zone wherever TIMESTAMP becomes text or JSON", async () => {
    const database = await stamped();
    try {
      const sql =
        "SELECT a::text AS cast_a, CAST(b AS VARCHAR) AS cast_b, 'at ' || a AS concat_a, b || '!' AS concat_b, CONCAT(a, '|', b) AS concat_fn, CONCAT_WS(',', a, b) AS ws, FORMAT('%s %L', a, b) AS formatted, TO_JSON(a) AS json_a, TO_JSON(b) AS json_b, JSON_BUILD_OBJECT('a', a, 'b', b) AS object, JSON_BUILD_ARRAY(a, b) AS array FROM t WHERE id = 1";
      const row = (await database.query(sql)).rows()[0] as Record<string, string>;
      expect({
        cast_a: row.cast_a,
        cast_b: row.cast_b,
        concat_a: row.concat_a,
        concat_b: row.concat_b,
        concat_fn: row.concat_fn,
        ws: row.ws,
        formatted: row.formatted,
        json_a: row.json_a,
        json_b: row.json_b,
        object: JSON.parse(row.object ?? "") as unknown,
        array: JSON.parse(row.array ?? "") as unknown,
      }).toEqual({
        cast_a: LOCAL,
        cast_b: ZONED,
        concat_a: `at ${LOCAL}`,
        concat_b: `${ZONED}!`,
        concat_fn: `${LOCAL}|${ZONED}`,
        ws: `${LOCAL},${ZONED}`,
        formatted: `${LOCAL} '${ZONED}'`,
        json_a: '"2024-01-02T10:00:00"',
        json_b: '"2024-01-02T10:00:00+00:00"',
        object: { a: "2024-01-02T10:00:00", b: "2024-01-02T10:00:00+00:00" },
        array: ["2024-01-02T10:00:00", "2024-01-02T10:00:00+00:00"],
      });
      const aggRow = (
        await database.query(
          "SELECT ARRAY_AGG(a ORDER BY id) AS agg, JSON_AGG(a ORDER BY id) AS json_agg FROM t",
        )
      ).rows()[0] as Record<string, unknown>;
      expect(aggRow.agg).toEqual(["2024-01-02T10:00:00.000000", "2024-03-04T05:06:07.500000"]);
      expect(JSON.parse(aggRow.json_agg as string)).toEqual([
        "2024-01-02T10:00:00",
        "2024-03-04T05:06:07.5",
      ]);
      expect(
        JSON.parse(
          (
            (await database.query("SELECT ROW_TO_JSON(t) AS r FROM t WHERE id = 1")).rows()[0] as {
              r: string;
            }
          ).r,
        ),
      ).toEqual({
        id: 1,
        a: "2024-01-02T10:00:00",
        b: "2024-01-02T10:00:00+00:00",
        note: "x",
      });
    } finally {
      await database.close();
    }
  });

  it("follows the column through views, CTEs, derived tables, set operations, subqueries, and windows", async () => {
    const database = await stamped();
    try {
      await database.execute("CREATE VIEW v AS SELECT id, a, b FROM t");
      const cases: Array<[string, unknown[]]> = [
        ["SELECT a::text AS a, b::text AS b FROM v WHERE id = 1", [{ a: LOCAL, b: ZONED }]],
        [
          "WITH s AS (SELECT id, a, b FROM t) SELECT a::text AS a, b::text AS b FROM s WHERE id = 1",
          [{ a: LOCAL, b: ZONED }],
        ],
        ["SELECT x::text AS x FROM (SELECT a AS x FROM t WHERE id = 1) d", [{ x: LOCAL }]],
        [
          "SELECT u::text AS u FROM (SELECT a AS u FROM t WHERE id = 1 UNION ALL SELECT a FROM t WHERE id = 2) s ORDER BY u",
          [{ u: LOCAL }, { u: "2024-03-04 05:06:07.5" }],
        ],
        ["SELECT (SELECT MAX(a) FROM t)::text AS m", [{ m: "2024-03-04 05:06:07.5" }]],
        [
          "SELECT id, CAST(LAG(a) OVER (ORDER BY id) AS TEXT) AS prev, 'x' || FIRST_VALUE(a) OVER (ORDER BY id) AS first FROM t ORDER BY id",
          [
            { id: 1, prev: null, first: `x${LOCAL}` },
            { id: 2, prev: LOCAL, first: `x${LOCAL}` },
          ],
        ],
        ["SELECT MIN(a)::text AS m, 'x' || MAX(b) AS n FROM t", [{ m: LOCAL, n: `x${ZONED}` }]],
        [
          "SELECT CASE WHEN id = 1 THEN a ELSE b END::text AS c, COALESCE(a, b)::text AS d, GREATEST(a, TIMESTAMP '2024-02-01')::text AS g FROM t WHERE id = 1",
          [{ c: ZONED, d: ZONED, g: "2024-02-01 00:00:00" }],
        ],
        [
          "SELECT (a + INTERVAL '1 hour')::text AS later, DATE_TRUNC('day', a)::text AS day FROM t WHERE id = 1",
          [{ later: "2024-01-02 11:00:00", day: "2024-01-02 00:00:00" }],
        ],
      ];
      for (const [sql, expected] of cases) {
        expect((await database.query(sql)).rows(), sql).toEqual(expected);
      }
    } finally {
      await database.close();
    }
  });

  it("renders TIMESTAMP inside generated columns, CHECK constraints, and RETURNING", async () => {
    const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await database.execute(
        "CREATE TABLE g (id INTEGER PRIMARY KEY, at TIMESTAMP, label TEXT GENERATED ALWAYS AS ('at ' || at) STORED, CHECK (at IS NULL OR at::text NOT LIKE '%+00'))",
      );
      await database.execute("INSERT INTO g (id, at) VALUES (1, '2024-01-02 10:00:00')");
      expect((await database.query("SELECT label FROM g")).rows()).toEqual([
        { label: `at ${LOCAL}` },
      ]);
      const updated = await database.execute(
        "UPDATE g SET at = at + INTERVAL '1 hour' WHERE id = 1 RETURNING at::text AS t, label",
      );
      expect(updated.rows()).toEqual([
        { t: "2024-01-02 11:00:00", label: "at 2024-01-02 11:00:00" },
      ]);
    } finally {
      await database.close();
    }
  });

  it("compares, orders, binds, and returns the same instants", async () => {
    const database = await stamped();
    try {
      expect(
        (
          await database.query(
            "SELECT a = b AS same, a - b AS diff, a < CAST('2024-01-02 10:00:01+00' AS TIMESTAMPTZ) AS earlier FROM t WHERE id = 1",
          )
        ).rows(),
      ).toEqual([{ same: true, diff: "00:00:00", earlier: true }]);
      const rows = (await database.query("SELECT a, b FROM t ORDER BY a")).rows();
      expect(rows[0]?.a).toBe("2024-01-02T10:00:00.000000");
      expect(rows[0]?.b).toBe("2024-01-02T10:00:00.000000Z");
      expect(
        (
          await database.query("SELECT id FROM t WHERE a = ?", [
            new Date("2024-03-04T05:06:07.500Z"),
          ])
        ).rows(),
      ).toEqual([{ id: 2 }]);
      expect(
        (await database.query("SELECT id FROM t WHERE a = '2024-01-02 10:00:00'")).rows(),
      ).toEqual([{ id: 1 }]);
    } finally {
      await database.close();
    }
  });

  describe("schema DSL", () => {
    const events = table("events", {
      id: column.integer().unique(),
      occurred: column.timestamp(),
      recorded: column.datetime().nullable(),
    });

    it("declares TIMESTAMP with column.timestamp() and keeps column.datetime() an instant", async () => {
      expectTypeOf<InferRow<typeof events>>().toEqualTypeOf<{
        id: number;
        occurred: Date;
        recorded: Date | null;
      }>();
      expect(events.columns.occurred).toMatchObject({ type: "datetime", withoutTimeZone: true });
      expect("withoutTimeZone" in events.columns.recorded).toBe(false);

      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await database.migrate(schema([events]));
        expect(await kinds(database, "events")).toEqual([
          ["id", false],
          ["occurred", true],
          ["recorded", false],
        ]);
        await database.insert("events", [
          { id: 1, occurred: new Date("2024-01-02T10:00:00Z"), recorded: null },
        ]);
        expect((await database.query("SELECT occurred::text AS t FROM events")).rows()).toEqual([
          { t: LOCAL },
        ]);
        expect((await database.migrate(schema([events]))).steps).toEqual([]);

        const evolved = table("events", {
          ...events.columns,
          noticed: column.timestamp().nullable(),
        });
        await database.migrate(schema([evolved]));
        expect((await kinds(database, "events")) as unknown[]).toContainEqual(["noticed", true]);
      } finally {
        await database.close();
      }
    });

    it("refuses to change a column's kind, and refuses it on a non-datetime column", async () => {
      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        await database.migrate(schema([events]));
        const flipped = table("events", {
          id: column.integer().unique(),
          occurred: column.datetime(),
          recorded: column.timestamp().nullable(),
        });
        await expect(database.migrate(schema([flipped]))).rejects.toThrow(
          "Column time zones cannot change: events.occurred is column.timestamp(), schema says column.datetime()",
        );
      } finally {
        await database.close();
      }
      expect(() =>
        table("bad", {
          id: column.integer().unique(),
          x: { ...column.string(), withoutTimeZone: true as const },
        }),
      ).toThrow("TIMESTAMP without time zone requires a datetime column: bad.x");
    });

    it("round-trips the kind through the wire format", () => {
      const restored = deserializeSchema(serializeSchema(schema([events])));
      expect(restored.tables[0]?.columns.occurred?.withoutTimeZone).toBe(true);
      expect(restored.tables[0]?.columns.recorded?.withoutTimeZone).toBeUndefined();
    });

    it("checks a declared view's kinds against its query", async () => {
      const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
      try {
        const matching = view("recent", {
          sql: "SELECT id, occurred, recorded FROM events",
          columns: {
            id: column.integer(),
            occurred: column.timestamp(),
            recorded: column.datetime().nullable(),
          },
        });
        await database.migrate(schema([events], { views: [matching] }));
        expect(await kinds(database, "recent")).toEqual([
          ["id", false],
          ["occurred", true],
          ["recorded", false],
        ]);
        const lying = view("lying", {
          sql: "SELECT id, occurred FROM events",
          columns: { id: column.integer(), occurred: column.datetime() },
        });
        await expect(
          database.migrate(schema([events], { views: [matching, lying] })),
        ).rejects.toThrow(/View lying|without time zone/i);
      } finally {
        await database.close();
      }
    });
  });
});
