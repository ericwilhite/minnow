/**
 * `createBackgroundYield` (task.ts) on a virtual-time event loop: foreground messages first, then
 * due timers, then background tasks (`scheduler.postTask(…, { priority: "background" })`).
 * Law: F8 ruling 1 and the engine owner's design review. Optional maintenance (the idle fold)
 * yields behind foreground work. It still finishes within a bound when someone waits on it
 * (escalation), and it makes progress under a saturating foreground stream (aging, one slice per
 * `TIMER_TURN_MS`). Without `postTask`, it takes a timer turn while dispatch is pending.
 */
import { describe, expect, it } from "vitest";
import {
  TIMER_TURN_MS,
  TaskClock,
  YIELD_INTERVAL_MS,
  createBackgroundYield,
  createYieldTask,
  type BackgroundHost,
} from "./task.js";

class ModelLoop {
  now = 0;
  readonly #messages: Array<() => void> = [];
  readonly #timers: Array<{ due: number; order: number; run: () => void }> = [];
  readonly #background: Array<() => void> = [];
  #order = 0;
  readonly log: string[] = [];
  readonly clock = new TaskClock(() => this.now);
  host(background: boolean): BackgroundHost {
    return {
      setTimeout: (run, ms) => {
        this.#timers.push({ due: this.now + Math.max(0, ms), order: this.#order++, run });
        return 0;
      },
      MessageChannel: ((loop: ModelLoop) =>
        class {
          readonly port1: { onmessage: (() => void) | null } = { onmessage: null };
          readonly port2 = {
            postMessage: () => {
              loop.#messages.push(() => this.port1.onmessage?.());
            },
          };
        })(this) as unknown as new () => MessageChannel,
      now: () => this.now,
      ...(background
        ? {
            postBackground: (run: () => void) => {
              this.#background.push(run);
            },
          }
        : {}),
    };
  }
  /** A foreground request: a message task. */
  message(run: () => void): void {
    this.#messages.push(run);
  }
  timer(run: () => void, ms: number): void {
    this.#timers.push({ due: this.now + ms, order: this.#order++, run });
  }
  step(): boolean {
    const message = this.#messages.shift();
    if (message !== undefined) {
      message();
      return true;
    }
    this.#timers.sort((a, b) => a.due - b.due || a.order - b.order);
    const timer = this.#timers[0];
    if (timer !== undefined && (timer.due <= this.now || this.#background.length === 0)) {
      this.#timers.shift();
      this.now = Math.max(this.now, timer.due);
      timer.run();
      return true;
    }
    const background = this.#background.shift();
    if (background !== undefined) {
      background();
      return true;
    }
    return false;
  }
}

const drain = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

async function runUntil(loop: ModelLoop, done: () => boolean, limitMs: number): Promise<void> {
  await drain();
  while (!done() && loop.now <= limitMs) {
    if (!loop.step()) break;
    await drain();
  }
}

/** A fold of `slices` 4 ms slices, pausing through `pause` between them. */
function fold(loop: ModelLoop, slices: number, pause: () => Promise<void>) {
  const state = { done: 0, finishedAt: -1 };
  void (async () => {
    for (let s = 0; s < slices; s++) {
      loop.now += YIELD_INTERVAL_MS;
      loop.log.push("fold");
      state.done++;
      await pause();
    }
    state.finishedAt = loop.now;
  })();
  return state;
}

/**
 * A foreground query that never ends early: 4 ms slices through the shared ordinary yield, as the
 * executor's driver yields (it takes a timer turn every `TIMER_TURN_MS`, R23).
 */
function saturate(loop: ModelLoop, normal: () => Promise<void>, until: () => boolean) {
  void (async () => {
    while (!until()) {
      loop.now += YIELD_INTERVAL_MS;
      await normal();
    }
  })();
}

describe("background yield", () => {
  it("a request arriving during a fold runs before the fold's next slice, and stamps the clock", async () => {
    const loop = new ModelLoop();
    const host = loop.host(true);
    const { pause } = createBackgroundYield(host, {
      normal: createYieldTask(host),
      urgent: () => false,
      busy: () => false,
      clock: loop.clock,
    });
    const epochs: number[] = [];
    const state = fold(loop, 10, async () => {
      // A request arrives while the fold runs its slice.
      loop.message(() => loop.log.push("request"));
      const before = loop.clock.epoch;
      await pause();
      epochs.push(loop.clock.epoch - before);
    });
    await runUntil(loop, () => state.finishedAt >= 0, 10_000);
    expect(state.done).toBe(10);
    // Every fold slice after the first follows the request that arrived during the one before.
    expect(loop.log.join(",")).toBe(Array(10).fill("fold,request").join(","));
    expect(new Set(epochs)).toEqual(new Set([1]));
  });

  it("escalates a waited-on fold to normal priority beside a saturating foreground", async () => {
    const loop = new ModelLoop();
    const host = loop.host(true);
    let waited = -1;
    const normal = createYieldTask(host);
    const background = createBackgroundYield(host, {
      normal,
      urgent: () => waited >= 0,
      busy: () => false,
      clock: loop.clock,
    });
    const slices: number[] = [];
    const state = fold(loop, 40, async () => {
      slices.push(loop.now);
      await background.pause();
    });
    // The foreground query; 20 ms in, one of its tasks is a writer that starts waiting on this
    // flush (as `#flushing` waiters do), while the fold's pause is already queued at background.
    void (async () => {
      while (state.finishedAt < 0) {
        loop.now += YIELD_INTERVAL_MS;
        if (waited < 0 && loop.now >= 20) {
          waited = loop.now;
          background.escalate();
        }
        await normal();
      }
    })();
    await runUntil(loop, () => state.finishedAt >= 0, 10_000);
    expect(state.done).toBe(40);
    // The pause already waiting resolves within a foreground slice or two, not at aging.
    const next = slices.find((at) => at > waited) ?? Infinity;
    expect(next - waited).toBeLessThanOrEqual(3 * YIELD_INTERVAL_MS);
    // Every later slice waits at most one foreground slice: 40 × (4 + 4). Aging alone (one slice
    // per one or two timer turns) would take over 2 s.
    expect(state.finishedAt).toBeLessThanOrEqual(40 * 2 * YIELD_INTERVAL_MS + TIMER_TURN_MS + 20);
  });

  it("ages: under a saturating foreground a fold still takes a slice every TIMER_TURN_MS", async () => {
    const loop = new ModelLoop();
    const host = loop.host(true);
    const normal = createYieldTask(host);
    const { pause } = createBackgroundYield(host, {
      normal,
      urgent: () => false,
      busy: () => false,
      clock: loop.clock,
    });
    const state = fold(loop, 1_000, pause);
    let stop = false;
    saturate(loop, normal, () => stop);
    await runUntil(loop, () => loop.now >= 1_000, 2_000);
    stop = true;
    // 1 s of foreground. The aging timer is due TIMER_TURN_MS after the last fold slice; in a loop
    // that services messages strictly first it runs at the foreground's next timer turn, at most
    // TIMER_TURN_MS later. So at least one slice per two turns (worst case); none without aging.
    expect(state.done).toBeGreaterThanOrEqual(Math.floor(1_000 / (2 * TIMER_TURN_MS + 8)));
    // And no more than aging gives: foreground keeps the rest.
    expect(state.done).toBeLessThanOrEqual(Math.ceil(1_000 / TIMER_TURN_MS) + 2);
  });

  it("without postTask, takes a timer turn while dispatch is pending", async () => {
    const loop = new ModelLoop();
    const host = loop.host(false);
    let pending = 0;
    const { pause } = createBackgroundYield(host, {
      normal: createYieldTask(host),
      urgent: () => false,
      busy: () => pending > 0,
      clock: loop.clock,
    });
    const state = fold(loop, 10, async () => {
      // A request is queued at the server, continued by a timer-task callback (IDB, a timer).
      pending++;
      loop.timer(() => {
        pending--;
        loop.log.push("request");
      }, 0);
      await pause();
    });
    await runUntil(loop, () => state.finishedAt >= 0, 10_000);
    expect(state.done).toBe(10);
    // A message-only yield would run the fold ahead of the due timer until TIMER_TURN_MS passed.
    expect(loop.log.join(",")).toBe(Array(10).fill("fold,request").join(","));
  });
});
