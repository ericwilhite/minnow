/**
 * The owner's longest block during long writes. A busy owner answers other tabs only between
 * tasks, and the client fails every caller once the owner sends nothing for 12 s
 * (owner/connector.ts), so no write loop may hold the owner's event loop for long. These run
 * writes over 60,000 rows with 192-character indexed keys and bound the longest stretch a 2 ms
 * interval timer could not run: 0.4 to 1.1 s for the DELETE, CREATE INDEX and failed UPDATE on
 * loops that never yield, under 60 ms on loops that do. Staging and ROLLBACK stay under the bound
 * here either way; their loops grow past it only at several hundred thousand rows.
 */
import { expect, it } from "vitest";
import { openNativeOwner } from "../owner/native-boot.js";
import { ProtocolClient } from "../owner/client.js";
import { decodeResult } from "../owner/result.js";
import { MemoryBackend } from "../storage/memory-store.js";

/** Far below the 12 s silence bound, far above a slice, a GC pause or a loaded CI machine. */
const MAX_BLOCK_MS = 250;
const ROWS = 60_000;
/** Index keys share this prefix, so every comparison reads most of it. */
const PREFIX = `https://example.com/${"p".repeat(172)}`;

/** Runs `work`; the longest stretch (ms) the event loop could not run a 2 ms timer. */
async function longestBlock(work: () => Promise<unknown>): Promise<number> {
  let last = performance.now(),
    block = 0;
  const timer = setInterval(() => {
    const now = performance.now();
    block = Math.max(block, now - last);
    last = now;
  }, 2);
  try {
    await work().catch(() => undefined);
    return Math.max(block, performance.now() - last);
  } finally {
    clearInterval(timer);
  }
}

it("long writes, their rollbacks and a transaction's staging yield to the owner's other tasks", async () => {
  const owner = await openNativeOwner({ backend: new MemoryBackend(), memoryLimitBytes: 1 << 30 }),
    client = new ProtocolClient(),
    channel = new MessageChannel();
  owner.accept(channel.port2);
  await client.connect(channel.port1);
  const count = async () =>
    decodeResult(await client.query("SELECT count(*) FROM w")).tuples()[0]?.[0];
  const blocks: Record<string, number> = {};
  try {
    await client.query("CREATE TABLE w (id INTEGER PRIMARY KEY, a TEXT, b TEXT)");
    await client.query("CREATE INDEX w_a ON w (a)");
    for (let lo = 1; lo <= ROWS; lo += 20_000)
      await client.query(
        `INSERT INTO w SELECT i, $1 || CAST(i AS TEXT), $1 || CAST(i * 7 AS TEXT) FROM generate_series(${String(lo)}, ${String(Math.min(ROWS, lo + 19_999))}) AS i`,
        [PREFIX],
      );
    // StatementImpl.#backfill: an index's entries for every row.
    blocks.createIndex = await longestBlock(() => client.query("CREATE INDEX w_b ON w (b)"));
    // Statement rollback: an UPDATE of every row fails at its last row, and its index entries
    // are undone.
    blocks.statementRollback = await longestBlock(() =>
      client.query(
        `UPDATE w SET a = a || 'z', b = CASE WHEN id = ${String(ROWS)} THEN CAST(1 / 0 AS TEXT) ELSE b || 'z' END`,
      ),
    );
    expect(await count()).toBe(ROWS);
    // WritePathImpl.#writeStaged: a transaction's rows are staged as they grow, their index
    // entries copied; then the whole transaction is undone.
    await client.query("BEGIN");
    blocks.staged = await longestBlock(() => client.query("UPDATE w SET a = a || 'z'"));
    blocks.rollback = await longestBlock(() => client.query("ROLLBACK"));
    expect(await count()).toBe(ROWS);
    // ModifySpool.drain: every row's delete, through three indexes.
    blocks.delete = await longestBlock(() => client.query("DELETE FROM w"));
    expect(await count()).toBe(0);
  } finally {
    client.close();
    await owner.close();
  }
  expect(Object.entries(blocks).filter(([, block]) => block >= MAX_BLOCK_MS)).toEqual([]);
}, 600_000);
