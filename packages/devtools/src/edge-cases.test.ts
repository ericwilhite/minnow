import { describe, expect, it } from "vitest";
import { MinnowDatabase, column, schema, table } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { toCatalogFromDescription } from "./explorer/catalog.js";
import { toCsv, toInsertSql } from "./results/serialize.js";
import { sqlIdentifier, sqlLiteral } from "./sql/literal.js";
import { buildPageQuery, cursorFrom, pagingMode, type Sort } from "./sql/select.js";
import { splitStatements } from "./sql/split.js";
import { isEditableTarget, resolveTarget } from "./target.js";
import type { QueryRow } from "./types.js";
import { formatForInput, parseInput } from "./values.js";

describe("devtools editing, pagination, and serialization edge cases", () => {
  it("lazily populates primaryKeys on updateBatch and executes PK edits atomically", async () => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT)");
      await db.execute("INSERT INTO items VALUES (1, 'a'), (2, 'b'), (3, 'c')");
      const target = resolveTarget(db);
      expect(isEditableTarget(target)).toBe(true);
      if (!isEditableTarget(target)) return;

      // Call updateBatch WITHOUT calling listTables() first.
      const res = await target.updateBatch("items", {
        keys: [1],
        changes: { name: ["a-updated"] },
      });
      expect(res.updatedRowCount).toBe(1);

      // Multi-row PK edit where the second row collides with existing PK 3 must roll back the first!
      await expect(
        target.updateBatch("items", {
          keys: [1, 2],
          changes: { id: [10, 3] },
        }),
      ).rejects.toThrow();

      const after = await db.query("SELECT id, name FROM items ORDER BY id");
      expect(after.rows()).toEqual([
        { id: 1, name: "a-updated" },
        { id: 2, name: "b" },
        { id: 3, name: "c" },
      ]);
    } finally {
      await db.close();
    }
  });

  it("pages BYTEA keys/sorts and non-finite float values via offset without dropping rows or crashing", async () => {
    const binSchema = schema([
      table("blobs", {
        k: column.bytea().unique(),
        label: column.string(),
      }),
      table("metrics", {
        id: column.integer().unique(),
        score: column.number(),
        payload: column.bytea(),
      }),
    ]);

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(binSchema);
      await db.insert(
        "blobs",
        Array.from({ length: 12 }, (_, i) => ({
          k: new Uint8Array([0, i]),
          label: `b${String(i)}`,
        })),
      );
      await db.insert("metrics", [
        { id: 1, score: Number.NEGATIVE_INFINITY, payload: new Uint8Array([1]) },
        { id: 2, score: -1.5, payload: new Uint8Array([2]) },
        { id: 3, score: 0, payload: new Uint8Array([3]) },
        { id: 4, score: Number.POSITIVE_INFINITY, payload: new Uint8Array([4]) },
        { id: 5, score: Number.NaN, payload: new Uint8Array([5]) },
        { id: 6, score: Number.NaN, payload: new Uint8Array([6]) },
      ]);

      const catalog = toCatalogFromDescription(await db.describeCatalog());
      const blobsTable = catalog.find((t) => t.name === "blobs");
      const metricsTable = catalog.find((t) => t.name === "metrics");
      if (blobsTable === undefined || metricsTable === undefined) throw new Error("missing tables");

      expect(pagingMode(blobsTable)).toBe("offset");
      expect(pagingMode(metricsTable, { column: "payload", direction: "asc" })).toBe("offset");

      const readAll = async (
        tableInfo: typeof blobsTable,
        sort?: Sort,
        limit = 2,
      ): Promise<QueryRow[]> => {
        const collected: QueryRow[] = [];
        let cursor = undefined as ReturnType<typeof cursorFrom>;
        for (let page = 0; page < 20; page += 1) {
          const sqlText = buildPageQuery({
            table: tableInfo,
            filters: [],
            ...(sort === undefined ? {} : { sort }),
            ...(cursor === undefined ? {} : { cursor }),
            offset: collected.length,
            limit,
          });
          const res = await db.query(sqlText);
          const rows = res.rows() as unknown as QueryRow[];
          collected.push(...rows);
          if (rows.length < limit) return collected;
          const last = rows[rows.length - 1];
          cursor = last === undefined ? undefined : cursorFrom(last, tableInfo, sort);
        }
        throw new Error("pagination did not terminate");
      };

      const blobRows = await readAll(blobsTable, undefined, 3);
      expect(blobRows).toHaveLength(12);

      const metricByPayload = await readAll(
        metricsTable,
        { column: "payload", direction: "asc" },
        2,
      );
      expect(metricByPayload).toHaveLength(6);

      const metricByScore = await readAll(metricsTable, { column: "score", direction: "asc" }, 2);
      expect(metricByScore).toHaveLength(6);
      expect(new Set(metricByScore.map((r) => r.id)).size).toBe(6);
    } finally {
      await db.close();
    }
  });

  it("emits runnable INSERT SQL for camelCase/keyword identifiers, BYTEA, and NaN/±Infinity", async () => {
    const complexSchema = schema([
      table("OrderItems", {
        id: column.integer().unique(),
        unitPrice: column.number(),
        select: column.string(),
        order: column.string(),
        payload: column.bytea(),
        emptyBin: column.bytea(),
        big: column.bigint(),
      }),
    ]);

    expect(sqlIdentifier("OrderItems")).toBe('"OrderItems"');
    expect(sqlIdentifier("unitPrice")).toBe('"unitPrice"');
    expect(sqlIdentifier("select")).toBe('"select"');
    expect(sqlIdentifier("order")).toBe('"order"');
    expect(sqlIdentifier("user")).toBe('"user"');
    expect(sqlIdentifier("plain_name")).toBe("plain_name");
    expect(sqlLiteral(Number.NaN, "number")).toBe("'NaN'::double precision");
    expect(sqlLiteral(Number.POSITIVE_INFINITY, "number")).toBe("'Infinity'::double precision");
    expect(sqlLiteral(Number.NEGATIVE_INFINITY, "number")).toBe("'-Infinity'::double precision");

    const sourceRows = [
      {
        id: 1,
        unitPrice: Number.NaN,
        select: "a'b",
        order: "first",
        payload: new Uint8Array([0x01, 0x02, 0xab]),
        emptyBin: new Uint8Array(0),
        big: 9007199254740993n,
      },
      {
        id: 2,
        unitPrice: Number.POSITIVE_INFINITY,
        select: "c",
        order: "second",
        payload: new Uint8Array([0xde, 0xad]),
        emptyBin: new Uint8Array(0),
        big: -9223372036854775808n,
      },
      {
        id: 3,
        unitPrice: Number.NEGATIVE_INFINITY,
        select: "d",
        order: "third",
        payload: new Uint8Array([0x00]),
        emptyBin: new Uint8Array(0),
        big: 0n,
      },
      {
        id: 4,
        unitPrice: -0,
        select: "neg-zero",
        order: "fourth",
        payload: new Uint8Array(0),
        emptyBin: new Uint8Array(0),
        big: 0n,
      },
    ] as unknown as QueryRow[];

    const columns = ["id", "unitPrice", "select", "order", "payload", "emptyBin", "big"];
    const script = toInsertSql("OrderItems", columns, sourceRows);
    expect(script).toContain("'-0'::double precision");

    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(complexSchema);
      for (const stmt of splitStatements(script)) {
        await db.execute(stmt.sql);
      }
      const loaded = (await db.query('SELECT * FROM "OrderItems" ORDER BY id')).rows();
      expect(loaded).toHaveLength(4);
      expect(Number.isNaN(loaded[0]?.unitPrice)).toBe(true);
      expect(loaded[0]?.select).toBe("a'b");
      expect(loaded[0]?.payload).toEqual(new Uint8Array([0x01, 0x02, 0xab]));
      expect(loaded[0]?.emptyBin).toEqual(new Uint8Array(0));
      expect(loaded[0]?.big).toBe(9007199254740993n);
      expect(loaded[1]?.unitPrice).toBe(Number.POSITIVE_INFINITY);
      expect(loaded[1]?.big).toBe(-9223372036854775808n);
      expect(loaded[2]?.unitPrice).toBe(Number.NEGATIVE_INFINITY);
      expect(Object.is(loaded[3]?.unitPrice, -0)).toBe(true);
    } finally {
      await db.close();
    }
  });

  it("guards toCsv on invalid Date, handles nested block comments and AS case/begin in splitStatements, and decodes BYTEA edits", async () => {
    // 1. toCsv on invalid Date does not throw RangeError.
    expect(toCsv(["id", "at"], [{ id: 1, at: new Date(Number.NaN) }])).toBe("id,at\n1,\n");

    // 2. splitStatements handles nested block comments and AS/qualified case/begin/end.
    expect(
      splitStatements("/* outer /* inner */ ; still comment */ SELECT 1; SELECT 2;").map(
        (s) => s.sql,
      ),
    ).toEqual(["/* outer /* inner */ ; still comment */ SELECT 1", "SELECT 2"]);

    expect(
      splitStatements(
        "SELECT 1 AS case; SELECT 2 AS begin; SELECT t.case, t.begin, t.end FROM t; SELECT 3;",
      ).map((s) => s.sql),
    ).toEqual([
      "SELECT 1 AS case",
      "SELECT 2 AS begin",
      "SELECT t.case, t.begin, t.end FROM t",
      "SELECT 3",
    ]);

    // 3. BYTEA cell editing via parseInput + updateBatch against real MinnowDatabase.
    const parsedBytes = parseInput("\\x0102ab", "string", false, undefined, "bytea");
    expect(parsedBytes).toEqual({ ok: true, value: new Uint8Array([0x01, 0x02, 0xab]) });
    expect(parseInput("\\x", "string", false, undefined, "BYTEA")).toEqual({
      ok: true,
      value: new Uint8Array(0),
    });
    expect(parseInput("\\x0", "string", false, undefined, "bytea").ok).toBe(false);
    expect(parseInput("not-hex", "string", false, undefined, "bytea").ok).toBe(false);
    expect(
      parseInput(formatForInput(new Uint8Array([0xde, 0xad])), "string", false, undefined, "bytea"),
    ).toEqual({ ok: true, value: new Uint8Array([0xde, 0xad]) });

    const byteaSchema = schema([
      table("bins", {
        id: column.integer().unique(),
        data: column.bytea(),
      }),
    ]);
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.migrate(byteaSchema);
      await db.insert("bins", [{ id: 1, data: new Uint8Array([0x00]) }]);
      const target = resolveTarget(db);
      expect(isEditableTarget(target)).toBe(true);
      if (!isEditableTarget(target) || !parsedBytes.ok) return;
      const updated = await target.updateBatch("bins", {
        keys: [1],
        changes: { data: [parsedBytes.value] },
      });
      expect(updated.updatedRowCount).toBe(1);
      const rows = (await db.query("SELECT id, data FROM bins WHERE id = 1")).rows();
      expect(rows).toEqual([{ id: 1, data: new Uint8Array([0x01, 0x02, 0xab]) }]);
    } finally {
      await db.close();
    }
  });
});
