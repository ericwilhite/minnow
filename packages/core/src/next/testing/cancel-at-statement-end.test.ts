/**
 * A cancellation that arrives once a write's statement end has begun does not settle its outcome
 * early: the end is the write's completion point (exec/run.ts `#finish`), and the write reports
 * its outcome when the end finishes. Here the end finishes and is then held; the caller aborts in
 * the hold, the outcome stays pending, and once released it is either the write (rows changed)
 * or its rollback (rows unchanged), never a mix: through the public owner, whose autocommit commits
 after the statement's end. #83 round 4: `cancel()` rejects `executed` at once while the producer runs,
 * but not once the statement's end has begun; a mutant that rejected there too survived every
 * test. Law: exec/executor.ts `Execution` ("once its statement's end has begun, the write reports
 * its own outcome") and the DML completion point in exec/run.ts.
 */
import { expect, it } from "vitest";
import { StatementImpl } from "../write/transaction.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const [statement, expected] of [
  [
    "INSERT INTO t VALUES (3, 30)",
    [
      [1, 10],
      [2, 20],
      [3, 30],
    ],
  ],
  [
    "UPDATE t SET v = v + 1",
    [
      [1, 11],
      [2, 21],
    ],
  ],
  ["DELETE FROM t WHERE id = 1", [[2, 20]]],
] as const)
  it(`a cancel during the statement's end keeps the write's own outcome: ${statement}`, async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    /* eslint-disable-next-line @typescript-eslint/unbound-method -- restored in finally */
    const end = StatementImpl.prototype.end;
    let releaseEnd: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      releaseEnd = resolve;
    });
    const progress = { ending: false };
    try {
      await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
      await db.execute("INSERT INTO t VALUES (1, 10), (2, 20)");
      // The end runs, then is held: an abort in that hold comes after the completion point.
      StatementImpl.prototype.end = async function (this: StatementImpl, signal?: AbortSignal) {
        await end.call(this, signal);
        progress.ending = true;
        await gate;
      };
      const caller = new AbortController();
      const outcome = db.execute(statement, [], { signal: caller.signal }).then(
        () => "ended",
        (error: unknown) => error,
      );
      for (let i = 0; i < 200 && !progress.ending; i++) await turn();
      expect(progress.ending, "the statement's end began").toBe(true);
      caller.abort(new Error("caller"));
      const pending = Symbol("pending");
      for (let i = 0; i < 20; i++) await turn();
      expect(
        await Promise.race([outcome, Promise.resolve(pending)]),
        "the outcome waits for the end it began",
      ).toBe(pending);
      releaseEnd();
      const settled = await outcome;
      StatementImpl.prototype.end = end;
      const now = (await db.query("SELECT id, v FROM t ORDER BY id"))
        .rows()
        .map((row) => [Number((row as { id: unknown }).id), Number((row as { v: unknown }).v)]);
      if (settled === "ended") expect(now, "the write's effect").toEqual(expected);
      else
        expect(now, "rolled back whole").toEqual([
          [1, 10],
          [2, 20],
        ]);
    } finally {
      StatementImpl.prototype.end = end;
      releaseEnd();
      await db.close();
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  });
