/**
 * A statement that runs row triggers never waits for memory it holds itself.
 *
 * Law: memory/governor.ts `NativeGrantGroupOptions.holdings` (a request that could never be served
 * beside what its own statement keeps is refused, 53200, not left waiting) and
 * apps/site/content/docs/engine/transactions.mdx ("queues briefly until memory frees (or returns
 * `53200`").
 *
 * Open defect (also on the release branch, 527b6283a): `TriggerBatches` admits its own grant
 * (`triggers#N`), which `StatementImpl.waitingHoldings` reports but the executing query does not
 * (exec/run.ts `QueryRuntime.waitingHoldings` and `QueryExecution.#beside`). The governor counts
 * that grant as other work that is running, so the statement's own read waits for it for good, and
 * every later writer behind it.
 */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const MiB = 1024 * 1024;

for (const cap of [22, 23])
  it.fails(
    `a DELETE with a row trigger in a transaction ends at ${String(cap)} MiB`,
    async () => {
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
    },
    30_000,
  );
