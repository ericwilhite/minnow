/** `resolveKeys`: which values are keys, in batches of every size, and what the call holds. */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import type { KeyInput } from "../owner/api.js";
import { MemoryBackend } from "../storage/memory-store.js";

let db: MinnowDatabase;
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
});
afterEach(() => db.close());

it("resolves many keys, and gives back as it was every value that is no key", async () => {
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const ids = Array.from({ length: 5_000 }, (_, k) => -1 - k);
  await db.insert("t", { columns: { id: Int32Array.from(ids) } });
  await db.execute("UPDATE t SET id = 10000 - id WHERE id % 3 = 0");
  const strange = ["x", null, 1.5, 2 ** 40, [], [-3], true, new Uint8Array(1), new Date(0)];
  const keys = ids.flatMap((id, k) => (k % 500 === 7 ? [id, strange[k % 9], id] : [id]));
  const current = await db.resolveKeys("t", keys as KeyInput[]);
  expect(current).toEqual(
    keys.map((key) => (typeof key === "number" && key < 0 && key % 3 === 0 ? 10_000 - key : key)),
  );
});

it("knows a moved key in each form that a write takes, and answers in the column's type", async () => {
  await db.execute(
    "CREATE TABLE t (at TIMESTAMP, n NUMERIC(6, 2), big BIGINT, PRIMARY KEY (at, n, big))",
  );
  const at = new Date("2026-01-02T03:04:05Z");
  await db.insert("t", [{ at, n: 1.5, big: 7 }]);
  await db.execute("UPDATE t SET big = 8");
  const [text] = (await db.query("SELECT at FROM t")).tuples()[0] ?? [];
  const current = (big: bigint) => [text, "1.50", big];
  const strange: KeyInput[] = [["2026-13-02", 1.5, 7], [at, null as never, 7], [at, 1.5], at];
  expect(
    await db.resolveKeys("t", [
      [text as string, "1.5", 7n],
      [at, 1.5, 7],
      [at, 1.5, 6],
      ...strange,
    ]),
  ).toEqual([current(8n), current(8n), [at, 1.5, 6], ...strange]);
});

// reference/api.mdx: "any other key comes back unchanged". Callers compare the answer by `===`.
it("gives back a key that has not moved in the type it was given", async () => {
  const given = [700, "700", -1, "-1", 700n, "none"];
  for (const type of ["TEXT", "INTEGER", "BIGINT", "NUMERIC(8, 2)"]) {
    await db.execute(`CREATE TABLE t (id ${type} PRIMARY KEY)`);
    await db.execute("INSERT INTO t VALUES (700), (-1), (-2)".replaceAll(/-?\d+/gu, "'$&'"));
    expect(await db.resolveKeys("t", given), type).toEqual(given);
    // Nor once another key has a forward.
    await db.execute("UPDATE t SET id = '900' WHERE id = '-2'");
    const moved = (await db.query("SELECT id FROM t WHERE id = '900'")).tuples()[0]?.[0];
    expect(await db.resolveKeys("t", [...given, "-2", -2]), type).toEqual([...given, moved, moved]);
    expect(await db.resolveKey("t", -1), type).toBe(-1);
    await db.execute("DROP TABLE t");
  }
});

it("keeps no memory, and none of its snapshot once it has answered", async () => {
  await db.execute("CREATE TABLE t (id TEXT PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES ('old')");
  await db.execute("UPDATE t SET id = 'new'");
  const used = async () => (await db.memoryStats()).usedBytes;
  const long = Array.from({ length: 3_000 }, (_, k) => `${"k".repeat(100)}${String(k)}`);
  await db.resolveKeys("t", [...long, "old"]);
  const before = await used();
  for (let round = 0; round < 20; round++)
    expect(await db.resolveKeys("t", [...long, "old"])).toEqual([...long, "new"]);
  await expect.poll(used).toBeLessThanOrEqual(before);
});

it("inflates no page to find a key once the forwards are compacted", async () => {
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  const ids = Array.from({ length: 5_000 }, (_, k) => k);
  await db.insert("t", { columns: { id: Int32Array.from(ids) } });
  await db.execute("UPDATE t SET id = id + 10000");
  await db.compact();
  const inflate = vi.spyOn(globalThis, "DecompressionStream");
  try {
    expect(await db.resolveKeys("t", [7, 4_000])).toEqual([10_007, 14_000]);
    expect(inflate).not.toHaveBeenCalled();
  } finally {
    inflate.mockRestore();
  }
});

it("in a read-only transaction answers from the transaction's snapshot", async () => {
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (-1)");
  await db.transaction(
    async (tx) => {
      expect(await tx.resolveKey("t", -1)).toBe(-1);
      const other = db.execute("UPDATE t SET id = 1 WHERE id = -1");
      expect(await tx.resolveKey("t", -1)).toBe(-1);
      void other;
    },
    { readOnly: true },
  );
  await expect.poll(() => db.resolveKey("t", -1)).toBe(1);
});

it("follows on from where a forward ends once the references in that key have moved", async () => {
  await db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY)");
  await db.execute(
    "CREATE TABLE c (id INTEGER REFERENCES p (id), line INTEGER, v INTEGER, PRIMARY KEY (id, line))",
  );
  await db.execute("INSERT INTO p VALUES (-1)");
  await db.execute("INSERT INTO c VALUES (-1, 3, 1)");
  await db.execute("UPDATE p SET id = 9 WHERE id = -1");
  await db.execute("DELETE FROM c");
  await db.execute("UPDATE p SET id = 10 WHERE id = 9");
  const keys = [
    [-1, 3],
    [9, 3],
    [-1, 4],
    [7, 3],
  ];
  const resolved = () => db.resolveKeys("c", keys);
  expect(await resolved()).toEqual([
    [10, 3],
    [10, 3],
    [10, 4],
    [7, 3],
  ]);
  for (const v of [2, 3])
    await db.execute(
      "INSERT INTO c VALUES (-1, 3, $1) ON CONFLICT (id, line) DO UPDATE SET v = excluded.v",
      [v],
    );
  await db.upsert("c", [{ id: -1, line: 3, v: 4 }]);
  const row = "WHERE id = -1 AND line = 3";
  expect((await db.query(`SELECT * FROM c ${row}`)).tuples()).toEqual([[10, 3, 4]]);
  // The key that the first forward ends at gets a forward of its own.
  await db.execute(`UPDATE c SET line = 5 ${row}`);
  expect(await resolved()).toEqual([
    [10, 5],
    [10, 5],
    [10, 4],
    [7, 3],
  ]);
  expect((await db.execute(`DELETE FROM c ${row}`)).affectedRows).toBe(1);
});

it("ends where keys that changed hands lead back to a key", async () => {
  await db.execute("CREATE TABLE p (id INTEGER PRIMARY KEY)");
  await db.execute(
    "CREATE TABLE c (id INTEGER REFERENCES p (id), line INTEGER, PRIMARY KEY (id, line))",
  );
  await db.execute("INSERT INTO p VALUES (1), (2)");
  await db.execute("INSERT INTO c VALUES (1, 3)");
  await db.execute("UPDATE p SET id = 3 - id");
  expect(await db.resolveKey("c", [1, 3])).toEqual([2, 3]);
  await db.execute("DELETE FROM c");
  await db.execute("DELETE FROM p WHERE id = 1");
  await db.execute("UPDATE p SET id = 1 WHERE id = 2");
  expect(
    await db.resolveKeys("c", [
      [1, 3],
      [2, 3],
    ]),
  ).toEqual([
    [1, 3],
    [1, 3],
  ]);
});

it("forgets a key by the clock of the page, also one that a test puts in place later", async () => {
  await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)");
  await db.execute("INSERT INTO t VALUES (-1), (-2)");
  await db.execute("UPDATE t SET id = 1 WHERE id = -1");
  const day = 24 * 60 * 60 * 1000,
    start = Date.now();
  vi.useFakeTimers({ toFake: ["Date"], now: start + 9 * day });
  try {
    expect(await db.resolveKey("t", -1)).toBe(1);
    await db.execute("UPDATE t SET id = 2 WHERE id = -2");
    vi.setSystemTime(start + 11 * day);
    expect(await db.resolveKeys("t", [-1, -2])).toEqual([-1, 2]);
    expect((await db.query("SELECT id FROM t WHERE id = -1")).rowCount).toBe(0);
    expect((await db.query("SELECT id FROM t WHERE id = -2")).rowCount).toBe(1);
  } finally {
    vi.useRealTimers();
  }
});
