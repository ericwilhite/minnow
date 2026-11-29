/**
 * `yieldTask` (exec/pipeline.ts `createYieldTask`) in a browser-like host: an event loop that
 * services message tasks strictly before timers (the worst case a user agent may choose; WebKit
 * was seen to starve timers behind messages, review B5-p2d-1). Law: the pipeline contract
 * (exec/pipeline.ts header, ruling R23): long work yields so the owner's other tasks, timers
 * included, run within about a slice; here a due timer must run within `TIMER_TURN_MS` plus a
 * slice of becoming due, however long the query runs.
 */
import { describe, expect, it } from "vitest";
import {
  TIMER_TURN_MS,
  TaskClock,
  YIELD_INTERVAL_MS,
  createYieldTask,
  yieldTask,
  type TaskHost,
} from "./pipeline.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";

/** A virtual-time event loop: messages first (FIFO), then due timers (by due time, FIFO). */
class ModelLoop {
  now = 0;
  readonly #messages: Array<() => void> = [];
  readonly #timers: Array<{ due: number; order: number; run: () => void }> = [];
  #order = 0;
  messagesRun = 0;
  timersRun = 0;
  readonly host: TaskHost = {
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
  };

  /** Runs one task (a message if any, else the earliest due timer); false when idle. */
  step(): boolean {
    const message = this.#messages.shift();
    if (message !== undefined) {
      this.messagesRun += 1;
      message();
      return true;
    }
    if (this.#timers.length === 0) return false;
    this.#timers.sort((a, b) => a.due - b.due || a.order - b.order);
    const timer = this.#timers.shift();
    if (timer === undefined) return false;
    this.now = Math.max(this.now, timer.due);
    this.timersRun += 1;
    timer.run();
    return true;
  }
}

/** Lets every microtask the last task queued run (a real macrotask turn). */
const drain = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

/**
 * A query of `slices` slices of `YIELD_INTERVAL_MS` virtual work, yielding between them, and an
 * owner timer due at `timerAt`: when that timer ran, and how many yields there were.
 */
async function run(slices: number, timerAt: number): Promise<{ firedAt: number; loop: ModelLoop }> {
  const loop = new ModelLoop();
  const yieldTask = createYieldTask(loop.host);
  const state = { firedAt: -1, done: false };
  loop.host.setTimeout(() => {
    state.firedAt = loop.now;
  }, timerAt);
  void (async () => {
    for (let s = 0; s < slices; s++) {
      loop.now += YIELD_INTERVAL_MS;
      await yieldTask();
    }
    state.done = true;
  })();
  await drain();
  while (!state.done || state.firedAt < 0) {
    if (!loop.step()) break;
    await drain();
  }
  return { firedAt: state.firedAt, loop };
}

describe("yieldTask takes timer turns where messages could starve timers", () => {
  it("a due timer runs within TIMER_TURN_MS plus a slice while a long query yields", async () => {
    // 4 s of virtual work in 4 ms slices; timers due early, mid-query and late.
    for (const timerAt of [0, 10, 1_234, 3_000]) {
      const { firedAt } = await run(1_000, timerAt);
      expect(firedAt, `timer due at ${String(timerAt)}`).toBeGreaterThanOrEqual(timerAt);
      expect(firedAt - timerAt).toBeLessThanOrEqual(TIMER_TURN_MS + YIELD_INTERVAL_MS);
    }
  });

  it("still yields mostly through messages (no timer clamp on every slice)", async () => {
    const { loop } = await run(1_000, 1e9);
    // About one timer turn per TIMER_TURN_MS of work: 4,000 ms / 50 ms = 80, of 1,000 yields.
    expect(loop.timersRun).toBeLessThanOrEqual(
      Math.ceil((1_000 * YIELD_INTERVAL_MS) / TIMER_TURN_MS) + 1,
    );
    expect(loop.messagesRun).toBeGreaterThan(900);
  });

  it("uses two chained immediates where setImmediate exists (Node)", async () => {
    let immediates = 0;
    let timeouts = 0;
    const yieldTask = createYieldTask({
      setImmediate: (callback) => {
        immediates += 1;
        setImmediate(callback);
      },
      setTimeout: (callback, ms) => {
        timeouts += 1;
        return setTimeout(callback, ms);
      },
      now: () => 1e9,
    });
    await yieldTask();
    await yieldTask();
    expect([immediates, timeouts]).toEqual([4, 0]);
  });
});

/**
 * Node's real event loop. Law (task.ts `createYieldTask`, ruling R23): when a yield resumes, every
 * timer due and every message delivered before it has run. An immediate runs in the check phase of
 * the turn it was queued in, so a single one queued from a message (the owner's dispatch: the poll
 * phase) or a timer callback resumes the work before them.
 */
describe("on Node, a yield resumes after the timers and messages due before it", () => {
  const spin = (ms: number) => {
    const start = performance.now();
    while (performance.now() - start < ms);
  };
  const entries = {
    "a message callback (poll phase)": () =>
      new Promise<void>((resolve) => {
        const { port1, port2 } = new MessageChannel();
        port1.onmessage = () => {
          port1.close();
          resolve();
        };
        port2.postMessage(null);
      }),
    "a timer callback": () => new Promise<void>((resolve) => setTimeout(resolve, 0)),
    "an immediate (check phase)": () => new Promise<void>((resolve) => setImmediate(resolve)),
  };
  for (const [entry, enter] of Object.entries(entries))
    it(`from ${entry}`, async () => {
      const seen: string[] = [];
      for (let round = 0; round < 20; round++) {
        await enter();
        // A holder: the callbacks' writes are invisible to narrowing.
        const ran = { timer: false, message: false };
        setTimeout(() => (ran.timer = true), 0);
        const { port1, port2 } = new MessageChannel();
        port1.onmessage = () => {
          ran.message = true;
          port1.close();
        };
        port2.postMessage(null);
        // Synchronous work past the timer's 1 ms: both are due before the yield.
        spin(3);
        await yieldTask();
        seen.push(
          `timer ${ran.timer ? "ran" : "waited"}, message ${ran.message ? "ran" : "waited"}`,
        );
      }
      expect(new Set(seen)).toEqual(new Set(["timer ran, message ran"]));
    });
});

describe("a sliced job resumed from a resolved promise keeps its deadline (R23.4)", () => {
  const spin = (ms: number) => {
    const start = performance.now();
    while (performance.now() - start < ms);
  };
  /**
   * The job spends a whole slice, queues an immediate, then blocks on an already-resolved
   * Promise (a downstream's `ready()` that is resolved when asked). Resuming it is a microtask,
   * not a task: if the slice is due, the runner must still take a task yield before the job's
   * next step, and any task yield runs an immediate queued before it. Phase order decides this,
   * not timing: without the yield the job resumes with the immediate still queued.
   */
  async function resumedAfterImmediate(slice: Slice): Promise<boolean> {
    const ran = { immediate: false };
    let seen: boolean | undefined;
    function* job(): SlicedJob<void> {
      spin(YIELD_INTERVAL_MS + 1);
      setImmediate(() => (ran.immediate = true));
      yield Promise.resolve();
      seen = ran.immediate;
    }
    await runSliced(job(), slice, () => undefined);
    if (seen === undefined) throw new Error("the job did not resume");
    return seen;
  }
  it("a due slice: the job resumes after a task yield", async () => {
    for (let round = 0; round < 20; round++) {
      const clock = new TaskClock(() => performance.now());
      expect(await resumedAfterImmediate(new Slice(YIELD_INTERVAL_MS, clock))).toBe(true);
    }
  });
  it("a slice not due: the job resumes at once (no task yield it does not need)", async () => {
    for (let round = 0; round < 20; round++) {
      const clock = new TaskClock(() => performance.now());
      expect(await resumedAfterImmediate(new Slice(Infinity, clock))).toBe(false);
    }
  });
});
