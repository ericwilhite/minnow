/**
 * A column view holds numbers, or bigints when a value needs them (docs/sql "Dates in column
 * views"). A table whose rows were updated is read in another way than one that was only filled,
 * and its sums are computed as bigints: the view must not show it.
 */
import { afterEach, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let db: MinnowDatabase | undefined;
afterEach(() => db?.close());

it("a column view holds numbers after an UPDATE too, and bigints only for a value past 2^53", async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute(
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, b BIGINT, at TIMESTAMPTZ, n NUMERIC(20, 2))",
  );
  await db.execute(
    `INSERT INTO t SELECT g, g, g, TIMESTAMPTZ '2026-01-01T00:00:00Z' + g * INTERVAL '1 second', g
     FROM generate_series(1, 100000) g`,
  );
  const view = async (sql: string) => {
    const result = await db?.query(sql);
    const column = result?.column(0);
    if (column === undefined) throw new Error("Missing column");
    const values = "coefficients" in column ? column.coefficients : column;
    if (!("repr" in values) || !("values" in values)) throw new Error("Not a 64-bit column");
    return { repr: values.repr, first: values.values[0], row: result?.tuples()[0]?.[0] };
  };
  const shapes = [
    "SELECT SUM(v) FROM t",
    "SELECT SUM(b) FROM t WHERE b < 1000",
    "SELECT b FROM t WHERE id = 7",
    "SELECT MAX(at) FROM t",
    "SELECT SUM(n) FROM t",
    "SELECT SUM(v) OVER (ORDER BY id) FROM t ORDER BY id DESC LIMIT 1",
  ];
  const before = [];
  for (const sql of shapes) before.push(await view(sql));
  expect(before.map(({ repr }) => repr)).toEqual(shapes.map(() => "safe"));
  await db.execute("UPDATE t SET v = v + 1, b = b + 1, n = n + 1");
  await db.execute("UPDATE t SET v = v - 1, b = b - 1, n = n - 1");
  const after = [];
  for (const sql of shapes) after.push(await view(sql));
  expect(after).toEqual(before);
  expect(after[0]).toEqual({ repr: "safe", first: 5_000_050_000, row: 5_000_050_000 });

  await db.execute("UPDATE t SET b = 9007199254740993 WHERE id = 7");
  expect(await view("SELECT b FROM t WHERE id = 7")).toEqual({
    repr: "int64",
    first: 9007199254740993n,
    row: 9007199254740993n,
  });
});

it("a view over many pages holds numbers, until one of its values needs a bigint", async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, at TIMESTAMPTZ, b BIGINT)");
  await db.execute(
    `INSERT INTO t SELECT g, TIMESTAMPTZ '2026-01-01T00:00:00Z' + g % 7 * INTERVAL '1 day', g
     FROM generate_series(1, 60000) g`,
  );
  const views = async () => {
    const result = await db?.query("SELECT id, at, b FROM t ORDER BY id");
    return ["at", "b"].map((name) => {
      const view = result?.column(name);
      if (view?.kind !== "timestamp" && view?.kind !== "int64") throw new Error("Missing view");
      expect(view.values.length).toBe(60_000);
      return { repr: view.repr, last: view.values[59_999] };
    });
  };
  const day = 86_400_000_000;
  const last = ((Date.UTC(2026, 0, 1) - Date.UTC(2000, 0, 1)) / 86_400_000 + (60_000 % 7)) * day;
  expect(await views()).toEqual([
    { repr: "safe", last },
    { repr: "safe", last: 60_000 },
  ]);
  await db.execute("UPDATE t SET b = 9007199254740993 WHERE id = 60000");
  expect(await views()).toEqual([
    { repr: "safe", last },
    { repr: "int64", last: 9007199254740993n },
  ]);
});
