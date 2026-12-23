/**
 * How many chunks a snapshot export takes, through the public API and the real writer.
 *
 * Law: owner/snapshot-api.ts, "One acknowledged chunk at a time": each chunk is a message to the
 * owner's worker and its answer. The transport's credit is 1 MiB, so an export's chunks grow with
 * its bytes, never with the pieces its writer hands over. Before, 885 KB took 955 of them.
 */
import { afterEach, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const databases: Array<{ close(): Promise<void> }> = [];
afterEach(async () => {
  for (const db of databases.splice(0)) await db.close();
});

async function open(rows: number, backend = new MemoryBackend()) {
  const db = await MinnowDatabase.open({ backend });
  databases.push(db);
  if (rows > 0) {
    await db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, k INTEGER, s TEXT NOT NULL)");
    await db.execute("CREATE INDEX t_k ON t (k)");
    await db.insert(
      "t",
      Array.from({ length: rows }, (_, i) => ({
        id: i,
        k: i % 3 === 0 ? null : i % 50,
        s: `row ${String(i)} ${"x".repeat(150)}`,
      })),
    );
  }
  return db;
}

it.each([
  [1, 1],
  [2_000, 1],
  [16_000, 7],
])("exports %i rows in at most %i chunks, one progress report each", async (rows, most) => {
  const db = await open(rows);
  const chunks: Uint8Array[] = [];
  let reports = 0;
  for await (const chunk of db.exportSnapshotStream({
    onProgress: ({ phase }) => {
      if (phase === "transfer") reports++;
    },
  }))
    chunks.push(chunk);
  expect(chunks.length).toBeLessThanOrEqual(most);
  expect(reports).toBe(chunks.length);
  const bytes = chunks.reduce((sum, chunk) => sum + chunk.length, 0);
  expect(chunks.length).toBeLessThanOrEqual(Math.floor(bytes / (512 * 1024)) + 1);
  for (const chunk of chunks) expect(chunk.buffer.byteLength).toBeLessThanOrEqual(1 << 20);

  // The archive is whole: its rows come back.
  const backend = new MemoryBackend();
  const target = await open(0, backend);
  await target.importSnapshotStream(
    (async function* () {
      yield* chunks;
    })(),
  );
  // The import ends its connection; the next open reads what it wrote.
  await target.close();
  const restored = await open(0, backend);
  const sum = "SELECT count(*)::int AS n, sum(id)::int AS ids, count(k)::int AS ks FROM t";
  expect((await restored.query(sum)).rows()).toEqual((await db.query(sum)).rows());
});

it.each(["break", "abort"])(
  "%s in the middle of an export ends it: a write and a new export run at once",
  async (how) => {
    const db = await open(16_000);
    const whole = await db.exportSnapshot();
    const abort = new AbortController();
    let got = 0;
    const reading = (async () => {
      for await (const chunk of db.exportSnapshotStream({ signal: abort.signal })) {
        got += chunk.length;
        if (how === "break") break;
        abort.abort(new Error("enough"));
      }
    })();
    if (how === "break") await reading;
    else await expect(reading).rejects.toThrow("enough");
    expect(got).toBeGreaterThan(0);
    expect(got).toBeLessThan(whole.length);
    await db.execute("INSERT INTO t VALUES (100000, 1, 'after')");
    expect((await db.exportSnapshot()).length).toBeGreaterThan(got);
  },
);
