import { taskClock } from "../task.js";

/**
 * Runs `fn` with `taskClock.now` advancing past any yield interval on every read so every slice
 * boundary yields, always restoring the prior clock.
 */
export async function withAlwaysDueClock<T>(fn: () => Promise<T>): Promise<T> {
  const previous = taskClock.now;
  let tick = previous();
  taskClock.now = () => (tick += 1_000_000);
  try {
    return await fn();
  } finally {
    taskClock.now = previous;
    taskClock.begin();
  }
}
