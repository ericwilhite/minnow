/**
 * A write's outcome is the caller's reason at once on a cancel before its commit begins, also
 * while its statement's end validates or cascades; once the commit has begun, the write reports
 * the commit's outcome. Through the public owner, whose autocommit commits after the statement's
 * end. #83 round 4 review, P1: the statement's end was treated as the completion point, so a
 * foreign-key read inside it kept the outcome and the connected request pending with no commit
 * begun. Law: the lead's ruling on #83 (a cancelled outcome is prompt with the caller's reason
 * until the commit boundary; retirement waits for the reads) and exec/executor.ts `Execution`.
 *
 * Both sides of the boundary: the end runs and is then held, and the caller aborts in the hold
 * (prompt, rolled back whole, and the execution reports its cancellation after it retires, no
 * success summary); or the commit is held, and the caller aborts in it (the commit's outcome, the
 * write's effect).
 */
import { expect, it } from "vitest";
import { StatementImpl, TransactionImpl } from "../write/transaction.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import type { Execution } from "../exec/executor.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

const CASES = [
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
] as const;

const BEFORE = [
  [1, 10],
  [2, 20],
];

for (const side of ["statement end", "commit"] as const)
  for (const [statement, expected] of CASES)
    it(`a cancel during the ${side} of ${statement}`, async () => {
      const owner = await publicOwner();
      const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
      /* eslint-disable @typescript-eslint/unbound-method -- restored in finally */
      const end = StatementImpl.prototype.end;
      const commit = TransactionImpl.prototype.commit;
      /* eslint-enable @typescript-eslint/unbound-method */
      let release: () => void = () => undefined;
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      const progress = { held: false };
      try {
        await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
        await db.execute("INSERT INTO t VALUES (1, 10), (2, 20)");
        if (side === "statement end")
          // The end runs, then is held: still before the commit.
          StatementImpl.prototype.end = async function (this: StatementImpl, signal?: AbortSignal) {
            await end.call(this, signal);
            progress.held = true;
            await gate;
          };
        else
          TransactionImpl.prototype.commit = async function (
            this: TransactionImpl,
            ...args: Parameters<TransactionImpl["commit"]>
          ) {
            progress.held = true;
            await gate;
            return commit.apply(this, args);
          };
        // The statement's execution: its retirement waits for the end it began.
        const retired: { settled: boolean; executions: number; execution: Execution | null } = {
          settled: false,
          executions: 0,
          execution: null,
        };
        const engine = owner.engine as unknown as {
          prepare: (...args: unknown[]) => { execute: (request: unknown) => Execution };
        };
        const prepare = engine.prepare.bind(engine);
        engine.prepare = (...args: unknown[]) => {
          const prepared = prepare(...args);
          return {
            ...prepared,
            execute: (request: unknown) => {
              const execution = prepared.execute(request);
              retired.executions++;
              retired.execution ??= execution;
              void execution.settled().then(() => {
                retired.settled = true;
              });
              return execution;
            },
          };
        };
        const caller = new AbortController();
        const reason = new Error("caller");
        const outcome = db.execute(statement, [], { signal: caller.signal }).then(
          () => "ended" as const,
          (error: unknown) => error,
        );
        for (let i = 0; i < 200 && !progress.held; i++) await turn();
        expect(progress.held, `the ${side} is held`).toBe(true);
        caller.abort(reason);
        const pending = Symbol("pending");
        for (let i = 0; i < 20; i++) await turn();
        const early = await Promise.race([outcome, Promise.resolve(pending)]);
        if (side === "statement end") {
          expect(early, "before the commit: the caller's reason at once").toBe(reason);
          expect(retired.executions, "the statement's execution").toBe(1);
          expect(retired.settled, "retirement waits for the end it began").toBe(false);
        } else expect(early, "the commit began: its outcome waits for it").toBe(pending);
        release();
        const settled = await outcome;
        StatementImpl.prototype.end = end;
        TransactionImpl.prototype.commit = commit;
        const now = (await db.query("SELECT id, v FROM t ORDER BY id"))
          .rows()
          .map((row) => [Number((row as { id: unknown }).id), Number((row as { v: unknown }).v)]);
        if (side === "statement end") {
          expect(now, "rolled back whole").toEqual(BEFORE);
          // Retired, the rejected execution still reports its cancellation, and no success
          // summary (#83 round 5 review, P2: it later read `{state: "executed", rows: 1}`).
          await retired.execution?.settled();
          expect(
            { state: retired.execution?.state, summary: retired.execution?.summary },
            "a rejected outcome advertises no success",
          ).toEqual({ state: "cancelled", summary: null });
        } else {
          expect(settled, "the commit's outcome").toBe("ended");
          expect(now, "the write's effect").toEqual(expected);
        }
      } finally {
        StatementImpl.prototype.end = end;
        TransactionImpl.prototype.commit = commit;
        release();
        await db.close();
        await owner.close();
      }
      expect(owner.core.harness.governor.usedBytes).toBe(0);
    });
