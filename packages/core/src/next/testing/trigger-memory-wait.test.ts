/**
 * A statement that runs row triggers never waits for memory it holds itself.
 *
 * Law: memory/governor.ts `NativeGrantGroupOptions.holdings` (a request that could never be served
 * beside what its own statement keeps is refused, 53200, not left waiting) and
 * apps/site/content/docs/engine/transactions.mdx ("queues briefly until memory frees (or returns
 * `53200`").
 *
 * `TriggerBatches` admits its own grant (`triggers#N`), which `StatementImpl.waitingHoldings` reports
 * and the executing query did not: the governor took it for other work that runs, and the
 * statement's own read waited for it for good, with every later writer behind it.
 */
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const MiB = 1024 * 1024;

for (const cap of [22, 23])
  it(`a DELETE with a row trigger in a transaction ends at ${String(cap)} MiB`, async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: cap * MiB,
    });
    const stop = new AbortController();
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, u INT UNIQUE, g INT, v INT NOT NULL, pad TEXT)",
        "CREATE INDEX t_g ON t(g, v)",
        "CREATE TABLE lg (i INT, v INT)",
        "CREATE TRIGGER td AFTER DELETE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (OLD.id, OLD.v); END",
        "INSERT INTO t SELECT i, i, i % 17, i, 'p' || i FROM generate_series(1, 4000) s(i)",
      ])
        await db.execute(sql);
      let timer: ReturnType<typeof setTimeout> | undefined;
      const work = db.transaction((tx) =>
        tx.execute("DELETE FROM t WHERE id BETWEEN 334 AND 352", [], { signal: stop.signal }),
      );
      // Done, or refused with 53200: either ends the wait.
      const ended = work.then(
        () => "ended",
        () => "ended",
      );
      const outcome = await Promise.race([
        ended,
        new Promise<string>((resolve) => {
          timer = setTimeout(() => {
            resolve("still waiting after 5 s");
          }, 5_000);
        }),
      ]);
      clearTimeout(timer);
      stop.abort();
      await ended;
      expect(outcome).toBe("ended");
    } finally {
      stop.abort();
      await db.close();
    }
  }, 30_000);

/**
 * MERGE, ON CONFLICT and RETURNING fire row triggers as they write each row, and keep what their
 * AFTER bodies need in a grant of their own (`trigger rows#N`). Nothing reported it, so the
 * statement's own query waited for it for good. A first try that was refused memory never closed
 * it either: each such statement kept 10 KB until the page closed, and as "other work" that would
 * give memory back it left every later wait without an end.
 *
 * 11,000 rows waited; 32,000 are refused where the rows of the triggers no longer fit.
 */
for (const rows of [8_000, 11_000, 14_000, 32_000])
  it(`a MERGE of ${String(rows)} rows with a row trigger ends and gives everything back`, async () => {
    const owner = await publicOwner({ capBytes: 22 * MiB });
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const { governor } = owner.core.harness;
    const stop = new AbortController();
    try {
      for (const sql of [
        "CREATE TABLE t (id INT PRIMARY KEY, a INT, c TEXT)",
        "CREATE TABLE lg (id INT, o INT, n INT)",
        "CREATE TRIGGER tu AFTER UPDATE ON t FOR EACH ROW BEGIN INSERT INTO lg VALUES (NEW.id, OLD.a, NEW.a); END",
      ])
        await db.execute(sql);
      for (let from = 1; from <= rows; from += 3_000)
        await db.execute(
          `INSERT INTO t SELECT i, i, md5(i::text) FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 2_999))}) s(i)`,
        );
      // Done, or refused with 53200; still waiting when nothing in the governor moves for 3 s.
      let outcome: string | undefined;
      const work = db
        .execute(
          `MERGE INTO t USING (SELECT i AS k FROM generate_series(1, ${String(rows)}) s(i)) s ON t.id = s.k WHEN MATCHED THEN UPDATE SET a = a + 1`,
          [],
          { signal: stop.signal },
        )
        .then(
          () => (outcome ??= "done"),
          (error: unknown) => (outcome ??= String((error as { sqlState?: string }).sqlState)),
        );
      for (let quiet = 0, stamp = -1; outcome === undefined;) {
        await Promise.race([work, new Promise((resolve) => setTimeout(resolve, 100))]);
        quiet = governor.progressStamp === stamp ? quiet + 1 : 0;
        stamp = governor.progressStamp;
        if (quiet >= 30) outcome = "waits for good";
      }
      stop.abort();
      await work;
      expect(outcome).toBe(rows === 32_000 ? "53200" : "done");
      const written = rows === 32_000 ? 0 : rows;
      expect((await db.query("SELECT count(*)::int, sum(n - o)::int FROM lg")).tuples()[0]).toEqual(
        [written, written === 0 ? null : written],
      );
    } finally {
      stop.abort();
      await db.close();
      await owner.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 60_000);
