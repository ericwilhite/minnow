/** `resolveKeys`: which values are keys, in batches of every size, and what the call holds. */
import { afterEach, beforeEach, expect, it } from "vitest";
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

it("knows a key in each form that a write takes, and answers in the column's type", async () => {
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
  ).toEqual([current(8n), current(8n), current(6n), ...strange]);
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
