/**
 * When the live queries that a commit changed show their new results.
 *
 * Law: extensions/live-queries.mdx, "Results of one commit appear together". The changed results of
 * a round come in one turn if all are there within 200 ms after the first; what comes later comes in
 * turns of its own by the same rule, and neither holds the others up nor keeps them from the next
 * commit. Each result is one
 * committed state, never older than the one before it, and the last commit always arrives.
 *
 * The clock and the slow queries are the test's: a query with a closed gate runs until it opens.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { LIVE_TOGETHER_MS } from "../live/constants.js";
import type { LiveHandle } from "../live/runtime.js";
import { decodeFlatValue } from "./live-rounds.test.fixture.js";
import { setup } from "./live-runtime.test-support.js";

const reach = createReach("live rounds", [
  "a round in one turn",
  "a round of more queries than places",
  "a result there just in time",
  "a result on its own",
  "a commit while a slow query runs",
  "a slow query over several commits",
  "a quick query current beside slow ones",
  "results acknowledged late",
]);
afterAll(() => reach.assertReached());
beforeEach(() => {
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
});
afterEach(() => {
  vi.useRealTimers();
});

interface Shown {
  readonly n: number;
  readonly turn: number;
}
interface Query {
  readonly shown: Shown[];
  gate: { readonly opened: Promise<void>; readonly open: () => void } | null;
  /** The clock when its last run ended. */
  endedAt: number;
  running: number;
  handle: LiveHandle;
  owed: number | null;
  /** The application's code, which may close the query or throw. */
  onShown: (() => void) | null;
}

/** `count` live queries of one value that every commit raises. */
async function rounds(count: number) {
  const queries: Query[] = [];
  /** The queries that ran, in the order of their starts. */
  const starts: number[] = [];
  const active = await setup(undefined, (engine) => {
    const open = engine.openSession.bind(engine);
    engine.openSession = (...args) => {
      const session = open(...args);
      if (args[0] !== "live") return session;
      const plan = session.plan.bind(session),
        run = session.run.bind(session);
      let query: Query | undefined;
      session.plan = (sql) => {
        query = queries[Number(/AS q(\d+)/.exec(sql)?.[1])];
        return plan(sql);
      };
      session.run = (...input) => {
        const started = run(...input);
        const at = query;
        if (at === undefined) throw new Error("A run of no query");
        at.running++;
        starts.push(queries.indexOf(at));
        expect(at.running, "runs of one query at once").toBe(1);
        const gate = at.gate;
        const next = started.results.next.bind(started.results);
        let first = true;
        started.results.next = async () => {
          if (first && gate !== null) await gate.opened;
          first = false;
          return next();
        };
        const { cleaned } = started;
        return {
          ...started,
          results: started.results,
          cleaned: (cleaned ?? Promise.resolve()).then(() => {
            at.running--;
            at.endedAt = performance.now();
          }),
        };
      };
      return session;
    };
  });
  /** Lets everything run that needs no time to pass. */
  const settle = async () => {
    for (let quiet = 0, last = ""; quiet < 12;) {
      await new Promise((resolve) => setImmediate(resolve));
      const now = JSON.stringify([runtime?.stats, queries.map((q) => [q.running, q.shown.length])]);
      quiet = now === last ? quiet + 1 : 0;
      last = now;
    }
  };
  let committed = 0,
    turns = 0,
    turn: number | null = null,
    late = false;
  const { live: runtime } = active.engine;
  if (runtime === undefined) throw new Error("Missing live runtime");
  await active.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER)");
  await active.client.query("INSERT INTO t VALUES (1, 0)");
  const empty = runtime.retainedBytes;
  for (let at = 0; at < count; at++) {
    const query: Query = {
      shown: [],
      gate: null,
      endedAt: 0,
      running: 0,
      handle: undefined as unknown as LiveHandle,
      owed: null,
      onShown: null,
    };
    queries.push(query);
    query.handle = runtime.subscribe(
      `SELECT n AS q${String(at)} FROM t`,
      [],
      (result) => {
        // Microtasks run between turns, never inside one.
        if (turn === null) {
          turn = ++turns;
          queueMicrotask(() => (turn = null));
        }
        const n = decodeFlatValue(result.frames);
        expect(n, "a commit that exists").toBeLessThanOrEqual(committed);
        expect(n, "newer than the one before").toBeGreaterThan(query.shown.at(-1)?.n ?? -1);
        query.shown.push({ n, turn });
        if (late) query.owed = result.version;
        else queueMicrotask(() => query.handle.ack(result.version));
        query.onShown?.();
      },
      (error, version) => {
        if (error.message !== "the application's") expect.unreachable(error.message);
        queueMicrotask(() => query.handle.ack(version));
      },
      () => expect.unreachable("dropped"),
    );
  }
  await settle();
  expect(queries.every((q) => q.shown.at(-1)?.n === 0)).toBe(true);
  return {
    active,
    queries,
    starts,
    settle,
    commit: async () => {
      committed++;
      await active.client.query("UPDATE t SET n = n + 1");
      await settle();
    },
    pass: async (ms: number) => {
      for (let left = ms; left > 0; left -= 50) {
        await vi.advanceTimersByTimeAsync(Math.min(50, left));
        await settle();
      }
    },
    close: (query: Query | undefined) => {
      if (query?.gate !== null) return;
      let open: () => void = () => undefined;
      const opened = new Promise<void>((resolve) => (open = resolve));
      query.gate = { opened, open };
    },
    open: async (query: Query | undefined) => {
      query?.gate?.open();
      if (query !== undefined) query.gate = null;
      await settle();
    },
    ackLate: (on: boolean) => {
      late = on;
      if (on) return;
      for (const query of queries) {
        if (query.owed !== null) query.handle.ack(query.owed);
        query.owed = null;
      }
    },
    /** Closes everything, with the time that takes. */
    end: async () => {
      for (const query of queries) query.gate?.open();
      for (const query of queries) query.handle.close();
      await settle();
      const kept = runtime.retainedBytes - empty;
      const world = { open: true };
      void active.close().finally(() => (world.open = false));
      while (world.open) {
        await vi.advanceTimersByTimeAsync(50);
        await new Promise((resolve) => setImmediate(resolve));
      }
      expect(kept, "bytes of closed queries").toBe(0);
    },
    get committed() {
      return committed;
    },
  };
}
const turnsOf = (queries: readonly Query[], n: number) =>
  queries.map((query) => query.shown.find((shown) => shown.n === n)?.turn);

it("fourteen ordinary queries show a commit in one turn", async () => {
  const world = await rounds(14);
  try {
    for (let n = 1; n <= 3; n++) {
      await world.commit();
      const turns = turnsOf(world.queries, n);
      expect(turns[0]).toBeDefined();
      expect(new Set(turns).size).toBe(1);
      await world.pass(1_000);
    }
  } finally {
    await world.end();
  }
});

for (const [name, wait, together] of [
  ["as long as the window", LIVE_TOGETHER_MS - 1, true],
  ["longer than the window", LIVE_TOGETHER_MS + 1, false],
] as const)
  it(`a query that takes ${name} shows its result ${together ? "with the others" : "on its own"}`, async () => {
    const world = await rounds(5);
    const [slow, ...others] = world.queries;
    try {
      world.close(slow);
      await world.commit();
      await world.pass(wait);
      expect(turnsOf(others, 1).every((turn) => (turn === undefined) === together)).toBe(true);
      if (!together) {
        // The others go on with the next commit while it runs.
        await world.commit();
        await world.pass(LIVE_TOGETHER_MS);
        expect(turnsOf(others, 2)).not.toContain(undefined);
      }
      await world.open(slow);
      const turns = turnsOf(world.queries, 1);
      expect(turns).not.toContain(undefined);
      expect(new Set(turns).size).toBe(together ? 1 : 2);
      await world.pass(LIVE_TOGETHER_MS);
      expect(slow?.shown.at(-1)?.n).toBe(world.committed);
    } finally {
      await world.end();
    }
  });

it("a query gives its memory back whenever it closes, also from inside its own result", async () => {
  const world = await rounds(6);
  const [slow, before, inside, throws, both] = world.queries;
  try {
    world.close(slow);
    await world.commit();
    // Its result is there and waits for the slow one.
    expect(before?.shown).toHaveLength(1);
    before?.handle.close();
    if (inside === undefined || throws === undefined || both === undefined)
      throw new Error("Six queries");
    inside.onShown = () => inside.handle.close();
    throws.onShown = () => {
      throws.onShown = null;
      throw new Error("the application's");
    };
    both.onShown = () => {
      both.handle.close();
      throw new Error("the application's");
    };
    await world.open(slow);
    await world.pass(LIVE_TOGETHER_MS);
    expect(inside.shown).toHaveLength(2);
    expect(both.shown).toHaveLength(2);
  } finally {
    await world.end();
  }
});

it("results that missed the window come together too, and none waits longer than it", async () => {
  const world = await rounds(7);
  const slow = world.queries.slice(0, 3);
  try {
    for (const query of slow) world.close(query);
    await world.commit();
    await world.pass(LIVE_TOGETHER_MS);
    expect(turnsOf(world.queries, 1).filter((turn) => turn !== undefined)).toHaveLength(4);
    const [first, second, third] = slow;
    await world.open(first);
    await world.pass(100);
    await world.open(second);
    expect(turnsOf(slow, 1)).toEqual([undefined, undefined, undefined]);
    await world.pass(100);
    const [one, two, three] = turnsOf(slow, 1);
    expect(one).toBeDefined();
    expect(two).toBe(one);
    expect(three).toBeUndefined();
    // The last one waits for nobody.
    await world.open(third);
    expect(turnsOf(slow, 1)[2]).toBeGreaterThan(one ?? Infinity);
  } finally {
    await world.end();
  }
});

/** Makes the first `count` queries known as dear: more than 200 ms, had each run alone. */
async function dear(world: Awaited<ReturnType<typeof rounds>>, count: number) {
  const slow = world.queries.slice(0, count);
  for (const query of slow) world.close(query);
  await world.commit();
  while (slow.some((query) => query.gate !== null)) {
    // They share the time with up to seven others.
    await world.pass(8 * 300);
    for (const query of slow.filter((one) => one.running > 0)) await world.open(query);
  }
  await world.pass(LIVE_TOGETHER_MS);
  world.starts.length = 0;
}

it("cheap queries start first and follow every commit beside dear ones", async () => {
  const world = await rounds(20);
  try {
    await dear(world, 10);
    for (let at = 0; at < 10; at++) world.close(world.queries[at]);
    await world.commit();
    expect(world.starts.slice(0, 10).every((at) => at >= 10)).toBe(true);
    expect(world.starts.slice(10)).toHaveLength(7);
    // The first round waits for the dear ones as long as the window, the next ones not again.
    await world.pass(LIVE_TOGETHER_MS);
    for (let n = 0; n < 3; n++) {
      await world.commit();
      for (const query of world.queries.slice(10))
        expect(query.shown.at(-1)?.n).toBe(world.committed);
    }
  } finally {
    await world.end();
  }
});

it("a dear query that waited as long as it runs goes before newer cheap ones", async () => {
  const world = await rounds(12);
  try {
    await dear(world, 1);
    // Eight cheap ones take every place.
    for (let at = 4; at < 12; at++) world.close(world.queries[at]);
    const [first] = world.queries;
    world.close(first);
    await world.commit();
    const waited = !world.starts.includes(0);
    await world.pass(4_000);
    for (let at = 1; at < 4; at++) expect(world.queries[at]?.shown.at(-1)?.n).toBe(world.committed);
    expect(waited).toBe(true);
    world.starts.length = 0;
    await world.commit();
    await world.open(world.queries[4]);
    expect(world.starts[0]).toBe(0);
  } finally {
    await world.end();
  }
});

/** Gates closed at once: fewer than the places, so that one is always left. */
const MOST_SLOW = 6;
const STEP = fc.oneof(
  { weight: 4, arbitrary: fc.constant({ do: "commit" as const }) },
  { weight: 3, arbitrary: fc.record({ do: fc.constant("close" as const), at: fc.nat(19) }) },
  { weight: 3, arbitrary: fc.record({ do: fc.constant("open" as const), at: fc.nat(19) }) },
  {
    weight: 4,
    arbitrary: fc.record({
      do: fc.constant("pass" as const),
      ms: fc.constantFrom(10, 90, LIVE_TOGETHER_MS - 10, LIVE_TOGETHER_MS, 700),
    }),
  },
  { weight: 1, arbitrary: fc.record({ do: fc.constant("ack late" as const), on: fc.boolean() }) },
);

for (const seed of seedsFor("next-live-rounds", [0x40a1, 0x40a2, 0x40a3]))
  it(`every commit arrives, in order, and slow queries hold nobody up (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(3, 7, 14, 20),
        fc.array(STEP, { minLength: 8, maxLength: 24 }),
        async (count, steps) => {
          reach.beginHistory();
          const world = await rounds(count);
          const { queries } = world;
          let clock = performance.now(),
            committedAt = clock,
            late = false;
          try {
            for (const step of steps) {
              if (step.do === "commit") {
                const slow = queries.filter((q) => q.gate !== null && q.running > 0);
                if (slow.length > 0) reach.reach("a commit while a slow query runs");
                if (slow.some((q) => (q.shown.at(-1)?.n ?? 0) < world.committed - 1))
                  reach.reach("a slow query over several commits");
                await world.commit();
                committedAt = performance.now();
              } else if (step.do === "close") {
                if (queries.filter((q) => q.gate !== null || q.running > 0).length < MOST_SLOW)
                  world.close(queries[step.at % count]);
              } else if (step.do === "open") await world.open(queries[step.at % count]);
              else if (step.do === "pass") await world.pass(step.ms);
              else {
                late = step.on;
                if (late) reach.reach("results acknowledged late");
                world.ackLate(late);
                await world.settle();
              }
              clock = performance.now();
              // Whatever the slow ones do, a query that is not slow is current after the window.
              // A result that was sent may wait for the one before it: that takes another window.
              if (!late && clock - committedAt >= 2 * LIVE_TOGETHER_MS) {
                const quick = queries.filter((q) => q.gate === null && q.running === 0);
                for (const query of quick)
                  expect(query.shown.at(-1)?.n, "current").toBe(world.committed);
                if (quick.length > 0 && quick.length < count)
                  reach.reach("a quick query current beside slow ones");
              }
            }
            world.ackLate(false);
            for (const query of queries) await world.open(query);
            for (let n = 0; n < 3; n++) await world.pass(LIVE_TOGETHER_MS);
            expect(queries.map((q) => q.shown.at(-1)?.n)).toEqual(
              queries.map(() => world.committed),
            );

            // From rest: one commit, and one query that takes a while.
            const wait = [0, LIVE_TOGETHER_MS - 5, LIVE_TOGETHER_MS + 5][steps.length % 3] ?? 0;
            const slow = queries[steps.length % count];
            if (wait > 0) world.close(slow);
            await world.commit();
            await world.pass(wait);
            await world.open(slow);
            const turns = turnsOf(queries, world.committed);
            expect(turns).not.toContain(undefined);
            expect(new Set(turns).size).toBe(wait > LIVE_TOGETHER_MS ? 2 : 1);
            reach.reach(
              wait === 0
                ? "a round in one turn"
                : wait < LIVE_TOGETHER_MS
                  ? "a result there just in time"
                  : "a result on its own",
            );
            if (count > 8) reach.reach("a round of more queries than places");
          } finally {
            await world.end();
          }
        },
      ),
      { seed, numRuns: 12 },
    );
  });
