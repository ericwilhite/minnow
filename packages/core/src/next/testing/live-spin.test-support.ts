/** Turns a page that never gets another turn into a failed test. */
import { LiveAccount } from "../owner/live-account.js";

/** Nothing a test installs takes this long without a turn between. */
const TURN_LIMIT_MS = 5_000;
/** The real clock, also for a test that replaces the timers later. */
const now = performance.now.bind(performance);
const [start, stop] = [setInterval, clearInterval];

/**
 * A live store that asks for room again and again, without a turn between, stops every timer, that
 * of the test runner too. From now on such a request fails once no turn came for five seconds.
 * `ended()` throws what was found, and takes the guard away.
 */
export function guardTurns(): { ended(): void } {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- Called with its own `this` below.
  const room = LiveAccount.prototype.room;
  let turn = now();
  let found: Error | null = null;
  const beat = start(() => (turn = now()), 50);
  LiveAccount.prototype.room = function (this: LiveAccount, ...args) {
    if (now() - turn > TURN_LIMIT_MS)
      throw (found = new Error("A live query asks for room without end"));
    return room.apply(this, args);
  };
  return {
    ended() {
      stop(beat);
      LiveAccount.prototype.room = room;
      if (found !== null) throw found;
    },
  };
}
