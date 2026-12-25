/** Tells a wait that never ends from slow work by what moves, not by a time limit. */
import { QUIET_TICK_MS, QUIET_TICKS, type Governor } from "../memory/governor.js";
import { taskClock } from "../task.js";

/** Timer turns in a row without any movement after which nobody can move: many times what the
 * engine's own watch of a quiet wait takes (`MemoryGovernor.watchQuiet`), on the same event loop. */
const STILL_TURNS = 10 * QUIET_TICKS;
/** The same while no request waits: work between two steps of its store shows no movement. */
const IDLE_TURNS = 10 * STILL_TURNS;

/** `work`, or a rejection once nothing has moved for so long that nothing will. */
export async function orStuck<T>(
  governor: Governor,
  what: string,
  work: Promise<T>,
  onStuck: () => void,
): Promise<T> {
  let seen = -1,
    still = 0,
    timer: ReturnType<typeof setInterval> | undefined;
  const stuck = new Promise<never>((_, reject) => {
    timer = setInterval(() => {
      const waiting = Object.values(governor.queueLengths).some((length) => length > 0);
      const now = governor.progressStamp + taskClock.epoch;
      still = now === seen ? still + 1 : 0;
      seen = now;
      if (still < (waiting ? STILL_TURNS : IDLE_TURNS)) return;
      onStuck();
      reject(
        new Error(
          `${what}: nobody can move. ${JSON.stringify(governor.queueLengths)} wait, ` +
            `${String(governor.usedBytes)} of ${String(governor.capBytes)} bytes used`,
        ),
      );
    }, QUIET_TICK_MS);
  });
  try {
    return await Promise.race([work, stuck]);
  } finally {
    clearInterval(timer);
  }
}
