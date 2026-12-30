/**
 * A read that starts over when it was refused memory only because of work that ends by itself:
 *
 * - the owner's own work (a flush, a merge) goes first (`BehindOwnWorkError`). A statement asks for
 *   what it needs at once, holding nothing, and then waits its turn. Only a subquery or CTE asks
 *   later, while the statement keeps its own buffers, which that work may wait for;
 * - other reads that run beside it hold the memory (`BesideOthersError`). Each has its minimum, and
 *   a large value needs more than that when none of them can give any up.
 *
 * Nothing is wrong with the read. It gives back all it holds, waits for that work, and runs again.
 * It keeps no snapshot while it waits, since a write could wait for the rows a snapshot keeps.
 */
import { QueryCancelledError } from "../exec/errors.js";
import type { Execution, ExecutionSummary } from "../exec/executor.js";
import type { ResultFrame, ResultStream } from "../exec/result.js";
import { BehindOwnWorkError, BesideOthersError } from "../memory/governor.js";
import { followAbort } from "../signals.js";

/** Reads that start after it can refuse it again, but not for ever. */
export const READ_RESTARTS = 4;

export interface StartingOver {
  readonly results: ResultStream;
  readonly executed: Promise<ExecutionSummary>;
  /** Every execution has given back its resources. */
  settled(): Promise<void>;
}

const settledOf = (execution: Execution): Promise<void> =>
  (execution.settled?.() ?? execution.delivered).catch(() => undefined);

/** The reads of an owner that run now and that nothing outside it can hold up. */
export class RunningReads {
  readonly #running = new Map<Execution, Promise<void>>();
  /** Ends when the last read that started over has ended. */
  #last: Promise<void> = Promise.resolve();

  add(execution: Execution): void {
    const settled = settledOf(execution).then(() => {
      this.#running.delete(execution);
    });
    this.#running.set(execution, settled);
  }

  /** Ends when every read that runs beside `execution` now has ended; null when there is none. */
  beside(execution: Execution): Promise<unknown> | null {
    const others = [...this.#running].filter(([other]) => other !== execution);
    return others.length === 0 ? null : Promise.all(others.map(([, settled]) => settled));
  }

  /**
   * Waits for the reads that asked before, which run one at a time: together, they would refuse
   * each other again. The caller ends its own turn with what this resolves with.
   */
  async turn(): Promise<() => void> {
    const before = this.#last;
    let end!: () => void;
    this.#last = new Promise((resolve) => {
      end = resolve;
    });
    await before;
    return end;
  }
}

export interface Read {
  /** Runs it. Null when the database has changed so that it is another statement now. */
  start(): Execution | null | Promise<Execution | null>;
  /** It holds nothing until the next `start`. */
  rest(): void;
  readonly signal: AbortSignal;
  readonly running: RunningReads;
  /** Nothing outside the owner holds it up. */
  readonly endsByItself: boolean;
}

/** Goes on with `current`, which runs `read`. It starts over while its caller has seen nothing. */
export function startingOver(current: Execution, read: Read): StartingOver {
  const { signal, running } = read;
  let restarts = 0;
  let seen = false;
  let paced = false;
  let cancelled: QueryCancelledError | null = null;
  let turn: Promise<boolean> | null = null;
  /** The error of `current` is the read's. */
  let over = false;
  let stop!: () => void;
  const stopped = new Promise<void>((resolve) => {
    stop = resolve;
  });
  const isCancelled = () => cancelled !== null;
  const begin = (execution: Execution) => {
    current = execution;
    if (read.endsByItself) running.add(execution);
  };

  const again = async (from: Execution, beside: Promise<unknown> | null): Promise<boolean> => {
    const unfollow = followAbort(signal, stop);
    if (signal.aborted) stop();
    try {
      // What it kept is what the work waits for.
      await settledOf(from);
      // Until then its caller could still take the frames it had made.
      if (seen) return false;
      read.rest();
      let endTurn: (() => void) | null = null;
      if (beside !== null) {
        const mine = running.turn();
        await Promise.race([stopped, Promise.all([mine, beside])]);
        if (cancelled !== null || signal.aborted)
          void mine.then((end) => {
            end();
          });
        else endTurn = await mine;
      }
      if (cancelled !== null) throw cancelled;
      if (signal.aborted) throw new QueryCancelledError(signal.reason);
      const next = await read.start();
      if (next !== null) {
        begin(next);
        if (paced) next.results.pacedByCaller?.();
        if (isCancelled()) next.results.cancel(cancelled);
      }
      if (endTurn !== null)
        if (next === null || !read.endsByItself) endTurn();
        else void settledOf(next).then(endTurn);
      return next !== null;
    } finally {
      unfollow();
    }
  };
  /** Whether the read goes on in another execution than `from`, which failed with `error`. */
  const goesOn = (from: Execution, error: unknown): Promise<boolean> | boolean => {
    if (from !== current) return true;
    if (turn !== null) return turn;
    over ||= seen || restarts >= READ_RESTARTS;
    const beside = !over && error instanceof BesideOthersError ? running.beside(from) : null;
    over ||= beside === null && !(error instanceof BehindOwnWorkError);
    if (over) return false;
    restarts++;
    turn = again(from, beside);
    turn.then(
      (goes) => {
        if (goes) turn = null;
      },
      () => undefined,
    );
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
  begin(current);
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
        cancelled ??= new QueryCancelledError(reason);
        stop();
        current.results.cancel(reason);
      },
      pacedByCaller() {
        paced = true;
        current.results.pacedByCaller?.();
      },
    },
  };
}
