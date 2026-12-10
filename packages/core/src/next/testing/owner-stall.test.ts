/**
 * The owner's longest block. A busy owner answers other tabs only between tasks, and the client
 * fails every caller once the owner sends nothing for 12 s (owner/connector.ts). So no statement
 * may hold the owner's event loop for long: these run statements whose work grows with the data
 * and bound the longest stretch a 2 ms interval timer could not run. Scales are picked so the
 * unbounded loops block for seconds here and the bounded ones for a few tens of milliseconds.
 */
import { expect, it, vi } from "vitest";
import { openNativeOwner } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { decodeResult } from "../owner/result.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { WritePathImpl } from "../write/engine.js";

/** Far below the 12 s silence bound, far above a slice, a GC pause or a loaded CI machine. */
const MAX_BLOCK_MS = 400;

async function owner(memoryLimitBytes = 256 << 20) {
  const paths: WritePathImpl[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called on the captured path below.
  const maintain = WritePathImpl.prototype.startInitialMaintenance;
  const start = vi
    .spyOn(WritePathImpl.prototype, "startInitialMaintenance")
    .mockImplementation(function (this: WritePathImpl) {
      paths.push(this);
      maintain.call(this);
    });
  const opened = await openNativeOwner({ backend: new MemoryBackend(), memoryLimitBytes }),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  start.mockRestore();
  opened.accept(channel.port2);
  await client.connect(channel.port1);
  return {
    client,
    /** Folds the memtables into row groups, so scans read pages. */
    fold: async () => {
      const [path] = paths;
      if (path === undefined) throw new Error("write path");
      await path.recycleLog();
      await path.quiesce();
    },
    rows: async (sql: string, params: string[] = []) =>
      decodeResult(await client.query(sql, params)).tuples(),
    close: async () => {
      client.close();
      await opened.close();
    },
  };
}

/** Runs `work`; the longest stretch (ms) the event loop could not run a 2 ms timer. */
async function longestBlock<T>(work: () => Promise<T>): Promise<{ value: T; block: number }> {
  let last = performance.now(),
    block = 0;
  const timer = setInterval(() => {
    const now = performance.now();
    block = Math.max(block, now - last);
    last = now;
  }, 2);
  try {
    const value = await work();
    return { value, block: Math.max(block, performance.now() - last) };
  } finally {
    clearInterval(timer);
  }
}

it("LIKE never holds the owner for a whole batch of long rows", async () => {
  const db = await owner();
  try {
    await db.client.query("CREATE TABLE docs (id INTEGER PRIMARY KEY, body TEXT)");
    // 16 rows of 10,000 'a': a backtracking `%…z` costs about 150 ms a row here.
    await db.client.query("INSERT INTO docs SELECT i, $1 FROM generate_series(1, 16) AS i", [
      "a".repeat(10_000),
    ]);
    const suffix = await longestBlock(() =>
      db.rows("SELECT count(*) FROM docs WHERE id <= 16 AND body LIKE $1", [
        `%${"a".repeat(5000)}z`,
      ]),
    );
    expect(suffix.value).toEqual([[0]]);
    expect(suffix.block).toBeLessThan(MAX_BLOCK_MS);

    // A middle segment with `_` is still searched start by start (text × segment): about 20 ms
    // a 4,000-character row here, so 64 rows only stay bounded by yielding between rows.
    await db.client.query("DELETE FROM docs");
    await db.client.query("INSERT INTO docs SELECT i, $1 FROM generate_series(1, 64) AS i", [
      "a".repeat(4000),
    ]);
    const pattern = `%${"a_".repeat(1000)}z%`;
    const filter = () => db.rows("SELECT count(*) FROM docs WHERE body LIKE $1", [pattern]);
    const filtered = await longestBlock(filter);
    expect(filtered.value).toEqual([[0]]);
    expect(filtered.block).toBeLessThan(MAX_BLOCK_MS);
    const grouped = await longestBlock(() =>
      db.rows(
        "SELECT count(*) FROM (SELECT id, max(body) AS b FROM docs GROUP BY id) q WHERE b LIKE $1",
        [pattern],
      ),
    );
    expect(grouped.value).toEqual([[0]]);
    expect(grouped.block).toBeLessThan(MAX_BLOCK_MS);
    const projected = await longestBlock(() =>
      db.rows("SELECT id, body NOT LIKE $1 FROM docs ORDER BY id", [pattern]),
    );
    expect(projected.value).toEqual(Array.from({ length: 64 }, (_, k) => [k + 1, true]));
    expect(projected.block).toBeLessThan(MAX_BLOCK_MS);

    // The same rows read from row groups: the scan's residual filter, not the memtable's.
    await db.fold();
    const paged = await longestBlock(filter);
    expect(paged.value).toEqual([[0]]);
    expect(paged.block).toBeLessThan(MAX_BLOCK_MS);
    const matched = await longestBlock(() =>
      db.rows("SELECT count(*) FROM docs WHERE id > 60 AND body LIKE $1", [
        `%${"a_".repeat(1000)}%`,
      ]),
    );
    expect(matched.value).toEqual([[4]]);
    expect(matched.block).toBeLessThan(MAX_BLOCK_MS);
  } finally {
    await db.close();
  }
}, 120_000);
