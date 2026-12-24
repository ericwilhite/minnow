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
  QUIET_TICK_MS,
  QUIET_TICKS,
  type QuietOwner,
  reserveFor,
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
  const state = { still: true, moved: 0, taken: false, kept: [] as Grant[] };
  const owner: QuietOwner = {
    still: () => state.still,
    moved: () => state.moved,
    taken: () => state.taken,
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
    options: { holdings?: () => WaitingHoldings; growth?: "background" | "awaited" } = {},
  ) =>
    settled(
      governor
        .admitGroup({
          label,
          grants: [{ label: "part", minimumBytes: bytes, spillable: false }],
          signal: stop.signal,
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

it("leaves a reader waiting for an open transaction between statements, or for a parked cursor", async () => {
  const { governor, state, ask, hold } = await setup();
  const cursor = await hold("cursor", 1);
  state.taken = true;
  const reader = ask("reader", SHORT);
  expect(await after(reader)).toBe(PENDING);
  // The transaction ended; now only a cursor's caller could go on.
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  state.taken = false;
  expect(await after(reader)).toBe(PENDING);
  unpark();
  cursor.close();
  expect(await after(reader)).toMatchObject(refused);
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

it("watches nothing once the writer has closed", async () => {
  const { ask, unwatch } = await setup();
  unwatch();
  expect(await after(ask("reader", SHORT))).toBe(PENDING);
});
