/**
 * The quiet watch (`MemoryGovernor.watchQuiet`): the backstop of every wait for memory.
 *
 * Law (next/memory/README.md, "The backstop"; the memory guide): a statement finishes, or is
 * refused with 53200 and gives everything back. Nothing may wait for memory that only it, or
 * what waits for it, can give back. Each case has a holder whose figure leaves out a byte it
 * keeps for good, so the safety order counts that byte as finite and never refuses the wait
 * itself. Seen as an `INSERT ... SELECT` that waited forever for its own query's buffers, 1 KiB
 * short, on an otherwise idle database.
 */
import { afterEach, expect, it } from "vitest";
import {
  Governor,
  type Grant,
  holderChain,
  type PinSpace,
  QUIET_TICK_MS,
  QUIET_TICKS,
  type QuietOwner,
  reserveFor,
  SESSION_BYPASS_LIMIT,
  type WaitingHoldings,
} from "./governor.js";

const MiB = 1 << 20;
const CAP = 32 * MiB;
const USABLE = CAP - reserveFor(CAP);
const WRITER = 12 * MiB;
/** Many times what the watch takes to refuse a wait. */
const LONG = 6 * QUIET_TICKS * QUIET_TICK_MS;
const PENDING = "pending";

type Outcome = "served" | (Error & { sqlState?: string; overCap?: boolean });
const settled = (work: Promise<unknown>): Promise<Outcome> =>
  work.then(
    () => "served" as const,
    (error: unknown) => error as Error,
  );
const after = <T>(work: Promise<T>, ms = LONG): Promise<T | typeof PENDING> =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);
const refused = { sqlState: "53200" };

const opened: Array<{ close(): void }> = [];
afterEach(() => {
  for (const each of opened.splice(0)) each.close();
});

/** A governor beside an idle writer that keeps `WRITER` bytes and says all of it can come back. */
async function setup() {
  const governor = new Governor(CAP);
  const hold = async (label: string, bytes: number): Promise<Grant> => {
    const grant = await governor.admit({ label, minimumBytes: bytes, spillable: false });
    opened.push(grant);
    return grant;
  };
  const writer = await hold("writer", WRITER);
  const lent = { grants: [writer], retained: () => 0 };
  const chain = holderChain(governor, "writer");
  const state = { still: true, moved: 0, taken: false, idle: false, kept: [] as Grant[] };
  const owner: QuietOwner = {
    still: () => state.still,
    moved: () => state.moved,
    taken: () => state.taken,
    idleTransaction: () => state.idle,
    keeps: () => ({ grants: state.kept, lent }),
  };
  const unwatch = governor.watchQuiet(owner);
  opened.push({ close: unwatch });
  const stop = new AbortController();
  opened.push({
    close: () => {
      stop.abort(new Error("the case ended"));
    },
  });
  const ask = (
    label: string,
    bytes: number,
    options: {
      holdings?: () => WaitingHoldings;
      growth?: "background" | "awaited";
      includesProgress?: boolean;
    } = {},
  ) =>
    settled(
      governor
        .admitGroup({
          label,
          grants: [{ label: "part", minimumBytes: bytes, spillable: false }],
          signal: stop.signal,
          includesProgress: options.includesProgress === true,
          ...(options.holdings === undefined ? {} : { holdings: options.holdings }),
          ...(options.growth === undefined
            ? {}
            : { holdsCredit: chain, owner: lent, returns: () => [] }),
          ...(options.growth === "awaited" ? { statementWaits: true as const } : {}),
        })
        .then((grants) => {
          for (const grant of grants) grant.close();
        }),
    );
  /** The statement that holds the writer's turn. */
  const statement = (grants: Grant[]) => {
    state.taken = true;
    state.kept = grants;
    return { holdings: (): WaitingHoldings => ({ grants, lent }) };
  };
  return { governor, state, hold, ask, statement, unwatch, writer };
}
/** More than is free beside the writer, less than fits by the writer's figure. */
const SHORT = USABLE - WRITER + 1;

it("refuses a statement's wait that only its own writer could serve", async () => {
  const { ask, statement, hold } = await setup();
  const own = await hold("query", MiB);
  const wait = ask("query#1/buffers", SHORT - MiB, statement([own]));
  // 53200 `overCap`: the same statement on an idle database would meet it again.
  expect(await after(wait)).toMatchObject({ ...refused, overCap: true });
});

it.each([
  ["held rows would make room for it", MiB, { ...refused, overCap: false }],
  ["they would not", MiB / 2, { ...refused, overCap: true }],
])("says a shortage passes with the full storage: %s", async (_, passing, outcome) => {
  const { governor, ask, statement, hold, writer } = await setup();
  // Rows a full browser storage cannot take: held for good here, given back once there is room.
  const figure = () => passing;
  const kept = { grants: [writer], bytes: figure, passing: figure };
  governor.registerPermanent(figure, "rows", undefined, kept);
  // Its own MiB short, beside the MiB it holds: `SHORT` is the first request that does not fit.
  const own = await hold("query", MiB);
  expect(await after(ask("query#1/buffers", SHORT - 1, statement([own])))).toMatchObject(outcome);
});

it("refuses growth a statement awaits, and leaves the writer's own work queued", async () => {
  const { ask, statement } = await setup();
  statement([]);
  const flush = ask("flush", SHORT, { growth: "background" });
  const commit = ask("commit", SHORT, { growth: "awaited" });
  expect(await after(commit)).toMatchObject(refused);
  expect(await after(flush)).toBe(PENDING);
});

it("leaves the writer's own work queued with no statement beside it: refused, it fails the writer", async () => {
  const { ask } = await setup();
  expect(await after(ask("flush", SHORT, { growth: "background" }))).toBe(PENDING);
});

it("lets the others go on once it has refused one", async () => {
  const { ask, statement, hold } = await setup();
  const own = await hold("query", 8 * MiB);
  // A reader ahead of it fits only once the statement has given its memory back.
  const reader = ask("reader", SHORT - MiB);
  const wait = ask("query#1/buffers", SHORT - 8 * MiB, statement([own]));
  expect(await after(wait)).toMatchObject(refused);
  own.close();
  expect(await after(reader)).toBe("served");
});

it("refuses two statements that wait for each other, one at a time", async () => {
  const { ask, statement, hold } = await setup();
  const mine = await hold("query", 4 * MiB),
    theirs = await hold("reader", 4 * MiB);
  const reader = ask("reader/buffers", SHORT - 8 * MiB, {
    holdings: () => ({ grants: [theirs] }),
  });
  const wait = ask("query#1/buffers", SHORT - 8 * MiB, statement([mine]));
  // The youngest goes; what it held serves the other.
  expect(await after(wait)).toMatchObject(refused);
  mine.close();
  expect(await after(reader)).toBe("served");
});

it("refuses a reader beside an idle writer that gives nothing back", async () => {
  const { ask } = await setup();
  expect(await after(ask("reader", SHORT))).toMatchObject(refused);
});

it("refuses a reader beside idle credit that whoever comes first may use", async () => {
  const { governor, hold, ask } = await setup();
  const credit = 4096;
  const pool = await hold("shared idle credit", 0);
  const phase = await hold("phase", credit);
  expect(governor.transferCredit(phase, pool, credit)).toBe(true);
  phase.close();
  await governor.admitGroup({ label: "register", idleCredit: pool, grants: [] });
  // It is served from that credit too, and lacks as much as without it.
  expect(await after(ask("reader", SHORT + credit))).toMatchObject(refused);
  expect(pool.held).toBe(credit);
});

it.each<[string, (test: Awaited<ReturnType<typeof setup>>) => Promise<() => void>]>([
  [
    "another query runs",
    async ({ hold }) => {
      const other = await hold("other query", 1);
      return () => {
        other.close();
      };
    },
  ],
  [
    "the writer runs work of its own",
    ({ state }) => {
      state.still = false;
      return Promise.resolve(() => {
        state.still = true;
      });
    },
  ],
  [
    "a cache can still be emptied",
    ({ governor }) => {
      const cache = { label: "cache", evictableBytes: 1, evict: () => 0 };
      governor.registerCache(cache);
      return Promise.resolve(() => {
        cache.evictableBytes = 0;
      });
    },
  ],
  [
    "memory moves",
    ({ writer }) => {
      const timer = setInterval(() => {
        if (writer.allocate(1)) writer.free(1);
      }, QUIET_TICK_MS / 4);
      return Promise.resolve(() => {
        clearInterval(timer);
      });
    },
  ],
  [
    "the writer's work moves on",
    ({ state }) => {
      const timer = setInterval(() => {
        state.moved++;
      }, QUIET_TICK_MS / 4);
      return Promise.resolve(() => {
        clearInterval(timer);
      });
    },
  ],
])("goes on waiting while %s", async (_, begin) => {
  const test = await setup();
  const end = await begin(test);
  const wait = test.ask("query#1/buffers", SHORT, test.statement([]));
  expect(await after(wait)).toBe(PENDING);
  end();
  expect(await after(wait)).toMatchObject(refused);
});

it("leaves a reader waiting for an open transaction between statements, until it ends", async () => {
  const { state, ask, hold } = await setup();
  const rows = await hold("query of the transaction", 1);
  state.taken = state.idle = true;
  state.kept = [rows];
  const reader = ask("reader", SHORT);
  expect(await after(reader)).toBe(PENDING);
  state.taken = state.idle = false;
  rows.close();
  // Only the idle writer keeps memory now, for good: the same read would meet it again.
  expect(await after(reader)).toMatchObject({ ...refused, overCap: true });
});

/** Memory only an outside caller frees, `bytes` of it: a parked cursor's, or a live query's. */
const OUTSIDE = {
  "a parked cursor": async (
    { governor, hold }: Awaited<ReturnType<typeof setup>>,
    bytes: number,
  ) => {
    const cursor = await hold("cursor", bytes);
    const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
    return () => {
      unpark();
      cursor.close();
    };
  },
  "a live query": ({ governor }: Awaited<ReturnType<typeof setup>>, bytes: number) => {
    const cache = governor.registerCache({
      label: "live queries",
      evictableBytes: 0,
      pinnedBytes: bytes,
      evict: () => 0,
    });
    expect(cache.charge(bytes)).toBe(true);
    return Promise.resolve(() => {
      cache.release(bytes);
      cache.unregister();
    });
  },
};

// The memory guide: a statement that cannot fit beside an open cursor or a live query is refused,
// `overCap` false when closing them makes room for it. The writer keeps 1 byte more than it says.
it.each(Object.entries(OUTSIDE))(
  "refuses a reader beside %s, and says whether closing it helps",
  async (_, open) => {
    const test = await setup();
    const close = await open(test, 4 * MiB);
    const fits = test.ask("reader", SHORT - 4 * MiB);
    expect(await after(fits)).toMatchObject({ ...refused, overCap: false });
    close();
    expect(await after(test.ask("reader", SHORT - 4 * MiB))).toBe("served");
    // One byte there is not what this one lacks: it would not fit with it closed either.
    const closeSmall = await open(test, 1);
    expect(await after(test.ask("reader", SHORT))).toMatchObject({ ...refused, overCap: true });
    closeSmall();
    // A read that may use the reserve is judged with it.
    const closeLast = await open(test, 4 * MiB);
    const whole = test.ask("reader", CAP - WRITER, { includesProgress: true });
    expect(await after(whole)).toMatchObject({ ...refused, overCap: false });
    closeLast();
  },
);

it("counts what a cursor's snapshot keeps in the writer as coming back with the cursor", async () => {
  const { governor, ask, writer } = await setup();
  const pinned = 4 * MiB;
  const space: PinSpace = { union: (sets) => (sets.length === 0 ? 0 : pinned) };
  const lent = {
    grants: [writer],
    pins: space,
    retained: (pins: number) => Math.max(0, MiB - pins),
  };
  governor.waitForCaller(() => ({ grants: [], pins: () => ({ space }) }));
  const unwatch = governor.watchQuiet({
    still: () => true,
    moved: () => 0,
    taken: () => false,
    idleTransaction: () => false,
    keeps: () => ({ grants: [], lent }),
  });
  opened.push({ close: unwatch });
  expect(await after(ask("reader", SHORT))).toMatchObject({ ...refused, overCap: false });
});

it("refuses the reader that lacks room, not a younger one that waits behind it", async () => {
  const { governor, ask, hold } = await setup();
  const cursor = await hold("cursor", 4 * MiB);
  governor.waitForCaller(() => ({ grants: [cursor] }));
  const filler = await hold("other query", 4 * MiB);
  const own = await hold("rows", 1),
    keeps = { holdings: (): WaitingHoldings => ({ grants: [own] }) };
  const needsAll = ask("needs all", SHORT - 4 * MiB - 1, keeps),
    waitsBehind = ask("waits behind", USABLE - WRITER - 8 * MiB, keeps);
  // Two younger ones served past the oldest: from then on it goes first, and nothing passes it.
  const past = { label: "past", minimumBytes: 1, spillable: false, ...keeps };
  for (let k = 0; k < 2; k++) (await governor.admit(past)).close();
  filler.close();
  expect(await after(needsAll)).toMatchObject({ ...refused, overCap: false });
  expect(await after(waitsBehind)).toBe("served");
});

it("refuses the write that lacks room while a reader keeps coming back behind it", async () => {
  const { ask, statement } = await setup();
  statement([]);
  const commit = ask("commit", SHORT, { growth: "awaited" });
  const reads: Outcome[] = [];
  const reading = { on: true };
  const reader = (async () => {
    while (reading.on) reads.push(await ask("reader", 1));
  })();
  const outcome = await after(commit);
  reading.on = false;
  await reader;
  expect(outcome).toMatchObject(refused);
  // It had room all along, and only waited for its place in line.
  expect(new Set(reads)).toEqual(new Set(["served"]));
});

it("refuses the statement with the writer's turn beside a parked cursor, to be tried again", async () => {
  const { governor, ask, statement, hold } = await setup();
  const cursor = await hold("cursor", 4 * MiB);
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  // It would fit once the cursor is read or closed: `overCap` is false.
  const wait = ask("query#1/buffers", SHORT - 4 * MiB, statement([]));
  expect(await after(wait)).toMatchObject({ ...refused, overCap: false });
  unpark();
});

it("refuses a statement beside what a cache cannot give back yet, to be tried again", async () => {
  const { governor, ask, statement } = await setup();
  // As a live result that its page has not acknowledged.
  const cache = governor.registerCache({ evictableBytes: 0, evict: () => 0 });
  expect(cache.charge(4 * MiB)).toBe(true);
  const wait = ask("query#1/buffers", SHORT - 4 * MiB, statement([]));
  expect(await after(wait)).toMatchObject({ ...refused, overCap: false });
  cache.release(4 * MiB);
  expect(await after(ask("query#1/buffers", SHORT - 4 * MiB, statement([])))).toBe("served");
});

it("goes on waiting while a query it asked for memory still spills", async () => {
  const { governor, ask, statement } = await setup();
  const own = await governor.admit({ label: "query", minimumBytes: MiB, spillable: true });
  opened.push(own);
  let spilled: () => void = () => undefined;
  own.onReclaimRequest(
    () =>
      new Promise<void>((resolve) => {
        spilled = () => {
          resolve();
        };
      }),
  );
  const wait = ask("query#1/buffers", SHORT - MiB, statement([own]));
  expect(await after(wait)).toBe(PENDING);
  spilled();
  expect(await after(wait)).toMatchObject(refused);
});

it("refuses the read of an open transaction, and leaves the others to its caller", async () => {
  const { state, ask, statement } = await setup();
  const own = statement([]);
  state.idle = true;
  const read = ask("query of the transaction", SHORT, own),
    reader = ask("reader", SHORT);
  expect(await after(read, 2 * QUIET_TICKS * QUIET_TICK_MS)).toMatchObject(refused);
  expect(await after(reader)).toBe(PENDING);
});

it("tells a reader that keeps rows of its own that only the writer's memory was in its way", async () => {
  const { ask, hold } = await setup();
  const own = await hold("reader's rows", MiB);
  const wait = ask("query#2/buffers", SHORT - MiB, { holdings: () => ({ grants: [own] }) });
  expect(await after(wait)).toMatchObject({ ...refused, overCap: true });
});

it.each([
  ["it would fit without the other", 0, true],
  ["the live query is in its way too", 1, false],
])(
  "refuses the younger of two readers beside a live query first when for the older %s",
  async (...of) => {
    const [, more, ends] = of;
    const { governor, ask, hold } = await setup();
    const cache = governor.registerCache({
      label: "live queries",
      evictableBytes: 0,
      pinnedBytes: 1,
      evict: () => 0,
    });
    expect(cache.charge(1)).toBe(true);
    const mine = await hold("older reader's rows", 2 * MiB),
      theirs = await hold("younger reader's rows", MiB);
    // Beside the idle writer, whose figure says that all it keeps can come back.
    const free = USABLE - governor.usedBytes;
    const older = ask("older", free + MiB + more, { holdings: () => ({ grants: [mine] }) });
    const younger = ask("younger", free + 2 * MiB + more, {
      holdings: () => ({ grants: [theirs] }),
    });
    expect(await after(younger)).toMatchObject({ ...refused, overCap: false });
    expect(await after(older, 0)).toBe(PENDING);
    theirs.close();
    if (ends) expect(await after(older)).toBe("served");
    else expect(await after(older)).toMatchObject({ ...refused, overCap: false });
    mine.close();
    cache.release(1);
    cache.unregister();
  },
);

it("leaves a reader waiting while an open transaction's own rows go to its caller", async () => {
  const { governor, state, ask, hold } = await setup();
  const rows = await hold("query of the transaction", 1);
  state.taken = true;
  state.kept = [rows];
  const unpark = governor.waitForCaller(() => ({ grants: [rows] }));
  const reader = ask("reader", SHORT);
  expect(await after(reader)).toBe(PENDING);
  unpark();
  expect(await after(reader)).toMatchObject(refused);
});

it("refuses a reader beside a statement with the turn that waits for it, to be tried again", async () => {
  const { ask, statement, hold } = await setup();
  const kept = await hold("query of the statement", MiB);
  // The statement waits for no memory: for a reader to leave, say. What it keeps comes back.
  statement([kept]);
  expect(await after(ask("reader", SHORT))).toMatchObject({ ...refused, overCap: false });
});

/** A statement's wait for the writer's own work (`waitForWork`), and what it ends with. */
const work = (governor: Governor, options: { bytes?: number; applies?: boolean } = {}) => {
  const wait = { applies: options.applies ?? true, error: null as Error | null };
  const end = governor.waitForWork({
    label: "write path wait",
    applies: () => wait.applies,
    bytes: () => options.bytes ?? 0,
    refuse: (error) => {
      wait.error = error;
      end();
    },
  });
  opened.push({ close: end });
  return wait;
};
const pause = (ms = LONG) => new Promise<void>((resolve) => setTimeout(resolve, ms));

it("refuses a statement's wait for work that waits for the statement", async () => {
  const { governor, ask, statement, hold } = await setup();
  const kept = await hold("query of the statement", MiB);
  statement([kept]);
  const flush = ask("flush", SHORT, { growth: "background" });
  const wait = work(governor, { bytes: SHORT });
  await pause();
  expect(wait.error).toMatchObject(refused);
  // The writer's own work is never refused: it is served once the statement has unwound.
  expect(await after(flush, QUIET_TICK_MS)).toBe(PENDING);
});

/** Asks again 1 ms after each answer, until the case ends. Counts its refusals. */
const askingAgain = (ask: () => Promise<Outcome>) => {
  const client = { on: true, refusals: 0 };
  opened.push({
    close: () => {
      client.on = false;
    },
  });
  void (async () => {
    while (client.on) {
      if ((await ask()) !== "served") client.refusals += 1;
      await pause(1);
    }
  })();
  return client;
};

it.each([
  ["has room", 1],
  ["lacks room", SHORT],
])("ends a wait for work beside a client that asks again and %s", async (_, bytes) => {
  const { governor, ask, statement } = await setup();
  statement([]);
  void ask("flush", SHORT, { growth: "background" });
  const wait = work(governor, { bytes: SHORT });
  const client = askingAgain(() => ask("reader", bytes));
  await pause();
  expect(wait.error).toMatchObject(refused);
  expect(client.refusals).toBeGreaterThan(0);
});

it("ends a write that lacks room beside a client that asks again and lacks room too", async () => {
  const { ask, statement } = await setup();
  statement([]);
  const commit = ask("commit", SHORT, { growth: "awaited" });
  const client = askingAgain(() => ask("reader", SHORT));
  expect(await after(commit)).toMatchObject(refused);
  expect(client.refusals).toBeGreaterThan(0);
});

it("refuses a request before a wait for work, which may be all that wait needs", async () => {
  const { governor, ask, statement } = await setup();
  statement([]);
  const wait = work(governor);
  const reader = ask("reader", SHORT);
  expect(await after(reader, 2 * QUIET_TICKS * QUIET_TICK_MS)).toMatchObject(refused);
  expect(wait.error).toBeNull();
  await pause();
  expect(wait.error).toMatchObject(refused);
});

it.each<readonly [string, (test: Awaited<ReturnType<typeof setup>>) => Promise<() => void>]>([
  [
    "the writer works",
    ({ state }) => {
      state.still = false;
      return Promise.resolve(() => {
        state.still = true;
      });
    },
  ],
  [
    "a reader it may wait for runs",
    async ({ hold }) => {
      const reader = await hold("reader", 1);
      return () => {
        reader.close();
      };
    },
  ],
])("leaves a statement's wait for work alone while %s", async (_, begin) => {
  const test = await setup();
  test.statement([]);
  const end = await begin(test);
  const wait = work(test.governor);
  await pause();
  expect(wait.error).toBeNull();
  end();
  await pause();
  expect(wait.error).toMatchObject(refused);
});

it("leaves a wait for another client's open transaction alone", async () => {
  const { governor, state } = await setup();
  state.taken = state.idle = true;
  const wait = work(governor, { applies: false });
  await pause();
  expect(wait.error).toBeNull();
});

/**
 * A request that was passed twice goes first, and waits: a byte that no figure names is in its way.
 * The statement with the turn comes behind it, beside a live query's rows.
 */
async function heldBack(first: "keeps memory" | "keeps nothing", bytes: number) {
  const test = await setup();
  const { governor, hold, ask, statement } = test;
  // Of its two bytes one is the live query's; the other is for a page that a reader pins.
  const cache = governor.registerCache({
    label: "cache",
    evictableBytes: 0,
    pinnedBytes: 1,
    evict: () => 0,
  });
  expect(cache.charge(2)).toBe(true);
  opened.push({
    close: () => {
      cache.release(2);
      cache.unregister();
    },
  });
  const own = await hold("statement", 1),
    others = await hold("others", 1),
    rows = first === "keeps memory" ? await hold("rows", 1) : null;
  const turn = statement([own]);
  const kept = USABLE - governor.usedBytes;
  // It fits beside all that is named, and not beside the byte that is not. `others` ends.
  const passed = ask(
    "passed",
    kept + 2,
    rows === null ? {} : { holdings: () => ({ grants: [rows] }) },
  );
  for (let i = 0; i < SESSION_BYPASS_LIMIT; i++)
    expect(await after(ask("other", 1, { holdings: () => ({ grants: [others] }) }))).toBe("served");
  // A refused statement gives back what it keeps.
  void passed.then(() => rows?.close());
  const behind = ask("query#1/buffers", bytes, turn);
  return { ...test, passed, behind, others };
}

it.each(["keeps memory", "keeps nothing"] as const)(
  "refuses a request that goes first and lacks room once nothing runs, not those behind it: it %s",
  async (first) => {
    const { passed, behind, others } = await heldBack(first, MiB);
    // While another query runs, its end may serve the one that was passed: the order stands.
    expect(await after(behind)).toBe(PENDING);
    others.close();
    expect(await after(passed)).toMatchObject(refused);
    expect(await after(behind)).toBe("served");
  },
);

it.each(["keeps memory", "keeps nothing"] as const)(
  "refuses the statement with the turn behind a request that goes first when it does not fit: it %s",
  async (first) => {
    const { behind, others } = await heldBack(first, SHORT);
    others.close();
    // After the one that goes first, if that keeps the line from being looked at.
    expect(await after(behind, 3 * QUIET_TICKS * QUIET_TICK_MS)).toMatchObject(refused);
  },
);

it("refuses the statement with the turn behind a request that goes first, though a read waits", async () => {
  const { governor, behind, others } = await heldBack("keeps memory", SHORT);
  // Reads come before statements, so the queues of these are not looked at while it waits.
  const read = settled(others.makeRoom?.(CAP - WRITER) ?? Promise.resolve());
  expect(governor.queueLengths.reads).toBe(1);
  expect(await after(behind)).toMatchObject(refused);
  others.close();
  expect(await read).not.toBe("served");
});

/** Growth that a statement awaits, of a writer that says all it keeps stays. */
const growth = (test: Awaited<ReturnType<typeof setup>>, bytes: number) => {
  const { governor, writer } = test;
  const lent = { grants: [writer], retained: () => WRITER };
  const stop = new AbortController();
  opened.push({
    close: () => {
      stop.abort(new Error("the case ended"));
    },
  });
  return settled(
    governor
      .admitGroup({
        label: "growth of the statement",
        grants: [{ label: "part", minimumBytes: bytes, spillable: false }],
        signal: stop.signal,
        holdsCredit: holderChain(governor, "growth"),
        owner: lent,
        returns: () => [{ grant: writer, bytes: 0 }],
        statementWaits: true,
      })
      .then((grants) => {
        for (const grant of grants) grant.close();
      }),
  );
};

it("refuses the growth nothing can serve, not the readers behind it that ask again", async () => {
  const test = await setup();
  test.statement([]);
  // The writer's storage is at work, and may give something back.
  test.state.still = false;
  const wait = growth(test, SHORT);
  let refusals = 0;
  const reader = (async () => {
    while ((await test.ask("reader", 1, { holdings: () => ({ grants: [] }) })) !== "served") {
      refusals++;
      await pause(QUIET_TICK_MS / 5);
    }
  })();
  expect(await after(wait)).toBe(PENDING);
  expect(refusals).toBeGreaterThan(QUIET_TICKS);
  test.state.still = true;
  expect(await after(wait)).toMatchObject({ ...refused, overCap: true });
  await reader;
});

it("refuses a waiting statement that keeps what awaited growth needs, not the growth", async () => {
  const test = await setup();
  const rows = await test.hold("reader's rows", 4 * MiB);
  const wait = growth(test, SHORT - MiB);
  const reader = test.ask("reader", MiB, { holdings: () => ({ grants: [rows] }) });
  expect(await after(reader)).toMatchObject(refused);
  expect(await after(wait, 0)).toBe(PENDING);
  rows.close();
  expect(await after(wait)).toBe("served");
});

it("watches nothing once the writer has closed", async () => {
  const { ask, unwatch } = await setup();
  unwatch();
  expect(await after(ask("reader", SHORT))).toBe(PENDING);
});
