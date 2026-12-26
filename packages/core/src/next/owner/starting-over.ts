/**
 * A read that starts over when it was refused memory only because the owner's own work (a flush, a
 * merge) goes first (`BehindOwnWorkError`).
 *
 * A statement asks for what it needs at once, holding nothing, and then waits its turn. Only a
 * subquery or CTE asks later, while the statement keeps its own buffers. The work that goes first may
 * wait for those buffers, so the governor refuses the statement, and the work runs. Nothing is wrong
 * with the statement: it starts again from the same snapshot, now behind that work.
 */
import type { Execution, ExecutionSummary } from "../exec/executor.js";
import type { ResultFrame, ResultStream } from "../exec/result.js";
import { BehindOwnWorkError } from "../memory/governor.js";

/** Each start waits for one flush or merge to end, so a few are enough. */
export const READ_RESTARTS = 4;

export interface StartingOver {
  readonly results: ResultStream;
  readonly executed: Promise<ExecutionSummary>;
  /** Every execution has given back its resources. */
  settled(): Promise<void>;
}

/** `start` runs the read. It starts over only while its caller has seen nothing of it. */
export function startingOver(start: () => Execution, signal: AbortSignal): StartingOver {
  let current = start();
  let restarts = 0;
  let seen = false;
  let cancelled = false;
  let paced = false;
  let turn: Promise<boolean> | null = null;
  const settledOf = (execution: Execution) => execution.settled?.() ?? execution.delivered;

  /** Whether the read goes on in another execution than `from`, which failed with `error`. */
  const goesOn = (from: Execution, error: unknown): Promise<boolean> | boolean => {
    if (from !== current) return true;
    if (turn !== null) return turn;
    if (!(error instanceof BehindOwnWorkError) || seen || restarts >= READ_RESTARTS) return false;
    restarts++;
    turn = (async () => {
      // What it kept is what the work waits for.
      await settledOf(from).catch(() => undefined);
      if (cancelled || signal.aborted) return false;
      current = start();
      if (paced) current.results.pacedByCaller?.();
      return true;
    })().finally(() => {
      turn = null;
    });
    turn.catch(() => undefined);
    return turn;
  };
  const executed = async (): Promise<ExecutionSummary> => {
    for (;;) {
      const from = current;
      try {
        return await from.executed;
      } catch (error) {
        if (!(await goesOn(from, error))) throw error;
      }
    }
  };
  const took = <T extends ResultFrame | null | undefined>(frame: T): T => {
    if (frame !== undefined) seen = true;
    return frame;
  };
  return {
    executed: executed(),
    settled: () => settledOf(current),
    results: {
      columns: current.results.columns,
      async next() {
        for (;;) {
          const from = current;
          try {
            return took(await from.results.next());
          } catch (error) {
            if (!(await goesOn(from, error))) throw error;
          }
        }
      },
      poll() {
        const from = current;
        try {
          return took(from.results.poll());
        } catch (error) {
          // `next` waits for the other execution.
          if (goesOn(from, error) === false) throw error;
          return undefined;
        }
      },
      cancel(reason) {
        cancelled = true;
        current.results.cancel(reason);
      },
      pacedByCaller() {
        paced = true;
        current.results.pacedByCaller?.();
      },
    },
  };
}
