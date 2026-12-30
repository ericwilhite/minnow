/**
 * A live query delivers what the same statement returns when it runs once, in no more frames: it may
 * join small ones.
 *
 * Law: extensions/live-queries.mdx, "rows contain the current results", and rule 3 of
 * memory/governor.ts: an execution runs at the minimum it was admitted with. A result the live
 * query keeps is charged to the live queries, never to that minimum. The oracle is the ordinary
 * query, which hands each frame back.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { ClientResult, ProtocolClient } from "../owner/client.js";
import { decodeResult } from "../owner/result.js";
import type { Governor, Grant, MemoryAdmissionError } from "../memory/governor.js";
import type { OwnerEngine } from "../owner/engine.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { until } from "./live-runtime.test-support.js";

vi.setConfig({ testTimeout: 120_000 });

/** The frame window of a live query (live/runtime.ts). */
const WINDOW = 64 * 1024;

/** The text of a group's value: small ones share a frame, larger ones have one of their own. */
const LENGTHS = {
  short: 40,
  page: 3_000,
  "half a frame": 30_000,
  "larger than a frame": 90_000,
} as const;
type Length = keyof typeof LENGTHS;
const SHAPES = {
  "json aggregate, any order": "SELECT k, json_agg(v) AS j FROM d GROUP BY k",
  "text aggregate, any order": "SELECT k, string_agg(v, ',') AS j FROM d GROUP BY k",
  "json aggregate": "SELECT k, json_agg(v) AS j FROM d GROUP BY k ORDER BY k",
  "text aggregate": "SELECT k, string_agg(v, ',') AS j FROM d GROUP BY k ORDER BY k",
  "json per row": "SELECT id, k, json_build_object('v', v, 'k', k) AS j FROM d ORDER BY id",
  "join with a json aggregate":
    "SELECT d.id, d.k, g.j FROM d JOIN (SELECT k, json_agg(v) AS j FROM d GROUP BY k) g ON g.k = d.k ORDER BY d.id",
  "plain rows": "SELECT id, k, v FROM d ORDER BY id",
} as const;
type Shape = keyof typeof SHAPES;
const reach = createReach("live result frames", [
  ...(Object.keys(LENGTHS) as Length[]),
  ...(Object.keys(SHAPES) as Shape[]),
  "a large row after many small ones",
  "several frames",
  "another statement waits for memory",
]);
afterAll(() => reach.assertReached());

/** A statement that waits for memory: until it is served or ends, no other grant can grow. */
interface Waiting {
  readonly abort: () => void;
  /** Why it did not wait, which must not pass for a result beside one that does. */
  refused: unknown;
}
function wait(governor: Governor): Waiting {
  const controller = new AbortController();
  const waiting: Waiting = {
    abort: () => {
      controller.abort();
    },
    refused: null,
  };
  const minimumBytes = governor.usableCapacity(false) - 64 * 1024;
  if (governor.canAdmitNow(minimumBytes, false)) waiting.refused = "there was room";
  governor
    .admit({ label: "waits", minimumBytes, spillable: false, signal: controller.signal })
    .then(
      (grant) => {
        grant.close();
      },
      (error: unknown) => {
        if (!controller.signal.aborted) waiting.refused = error;
      },
    );
  return waiting;
}
/** Table `w`: so many columns that each buffer of a frame is short. */
async function wide(client: ProtocolClient, rows: number): Promise<void> {
  const columns = Array.from({ length: 150 }, (_, at) => String(at));
  await client.query(
    `CREATE TABLE w (id INTEGER PRIMARY KEY, ${columns.map((at) => `c${at} INTEGER`).join(", ")})`,
  );
  for (let from = 1; from <= rows; from += 1_500)
    await client.query(
      `INSERT INTO w SELECT i, ${columns.map((at) => `i + ${at}`).join(", ")}
       FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 1_499))}) i`,
    );
}
/** Calls `then` when a live query has taken the first frame of a result. */
function afterFirstFrame(engine: OwnerEngine, then: () => void): void {
  const open = engine.openSession.bind(engine);
  vi.spyOn(engine, "openSession").mockImplementation((...args) => {
    const session = open(...args);
    if (args[0] !== "live") return session;
    const run = session.run.bind(session);
    vi.spyOn(session, "run").mockImplementation((...input) => {
      const execution = run(...input);
      const next = execution.results.next.bind(execution.results);
      vi.spyOn(execution.results, "next").mockImplementation(async () => {
        const frame = await next();
        if (frame !== null) then();
        return frame;
      });
      return execution;
    });
    return session;
  });
}

for (const seed of seedsFor("next-live-result-frames", [0x2f4a1, 0x2f4a2]))
  it(`the rows of the ordinary query, in no more frames (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            length: fc.constantFrom(...(Object.keys(LENGTHS) as Length[])),
            rows: fc.integer({ min: 1, max: 400 }),
          }),
          { minLength: 2, maxLength: 4 },
        ),
        fc.boolean(),
        async (runs, pressed) => {
          reach.beginHistory();
          const owner = await publicOwner();
          const { governor } = owner.core.harness;
          let waiting = null as Waiting | null;
          if (pressed) afterFirstFrame(owner.engine, () => (waiting ??= wait(governor)));
          try {
            await owner.client.query(
              "CREATE TABLE d (id INTEGER PRIMARY KEY, k INTEGER, v TEXT NOT NULL)",
            );
            let id = 0;
            for (const [at, run] of runs.entries()) {
              const rows = run.length === "short" ? run.rows : 1 + (run.rows % 6);
              reach.reach(run.length);
              if (at > 0 && run.length !== "short" && runs[at - 1]?.length === "short")
                reach.reach("a large row after many small ones");
              await owner.client.query(
                `INSERT INTO d SELECT i, i, repeat('x', ${String(LENGTHS[run.length])}) || i
                 FROM generate_series(${String(id + 1)}, ${String(id + rows)}) AS g(i)`,
              );
              id += rows;
            }
            for (const [shape, sql] of Object.entries(SHAPES) as Array<[Shape, string]>) {
              const once = await owner.client.query(sql, [], { windowBytes: WINDOW });
              let live: ClientResult | null = null,
                error: Error | null = null;
              const handle = owner.client.subscribeLive(sql, [], {
                onResult: (result) => void (live = result),
                onError: (refused) => void (error = refused),
              });
              await until(() => live !== null || error !== null);
              handle.close();
              if (waiting !== null) {
                expect(waiting.refused, shape).toBeNull();
                reach.reach("another statement waits for memory");
              }
              waiting?.abort();
              waiting = null;
              expect(error, shape).toBeNull();
              const shown = live as unknown as ClientResult;
              const tuples = (result: ClientResult) =>
                [...decodeResult(result).tuples()].sort((a, b) => Number(a[0]) - Number(b[0]));
              expect(tuples(shown), shape).toEqual(tuples(once));
              // The end of each of its frames is the end of one of the query.
              const ends = (result: ClientResult) => {
                let end = 0;
                return result.frames.map((frame) => (end += frame.rowCount));
              };
              expect(ends(once), shape).toEqual(expect.arrayContaining(ends(shown)));
              reach.reach(shape);
              if (once.frames.length > 1) reach.reach("several frames");
            }
          } finally {
            await owner.close();
          }
        },
      ),
      { seed, numRuns: 10 },
    );
  });

/** The live runs that started. */
function countRuns(engine: OwnerEngine): () => number {
  const open = engine.openSession.bind(engine);
  let runs = 0;
  engine.openSession = (...args) => {
    const session = open(...args);
    const run = session.run.bind(session);
    if (args[0] === "live")
      session.run = (...input) => {
        runs++;
        return run(...input);
      };
    return session;
  };
  return () => runs;
}
const table = async (client: ProtocolClient, rows: number, width: number) => {
  await client.query("CREATE TABLE s (id INTEGER PRIMARY KEY, a TEXT, n INTEGER)");
  for (let from = 1; from <= rows; from += 500)
    await client.query(
      `INSERT INTO s SELECT i, repeat('b', ${String(width)}) || i, i
       FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 499))}) AS g(i)`,
    );
};

// A quarter of the cap without the reserve is the live share: 14 MiB at 64 MiB.
it("one result may take nearly the whole live share, beside a statement that waits", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  let waiting = null as Waiting | null;
  try {
    await table(owner.client, 11_700, 1_000);
    const runs = countRuns(owner.engine);
    const seen: string[] = [];
    const watch = () =>
      owner.client.subscribeLive("SELECT * FROM s", [], {
        onResult: (result) => void seen.push(`${String(decodeResult(result).rowCount)} rows`),
        onError: (refused) => void seen.push(refused.message),
      });
    const first = watch();
    await until(() => seen.length > 0);
    first.close();
    afterFirstFrame(owner.engine, () => (waiting ??= wait(owner.core.harness.governor)));
    const before = runs();
    const second = watch();
    // The room it asks for grows with each run, until the whole result fits.
    await until(() => seen.length > 1 || runs() - before > 10);
    expect(seen).toEqual(["11700 rows", "11700 rows"]);
    expect(waiting).toMatchObject({ refused: null });
    second.close();
  } finally {
    waiting?.abort();
    await owner.close();
  }
});

it("a run finishes beside a statement that waits, whose memory it could not give", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  const { governor } = owner.core.harness;
  let waiting = null as Waiting | null;
  await table(owner.client, 2_000, 1_000);
  const held = await governor.admit({ label: "held", minimumBytes: 16 << 20, spillable: false });
  try {
    afterFirstFrame(owner.engine, () => (waiting ??= wait(governor)));
    const seen: string[] = [];
    const handle = owner.client.subscribeLive("SELECT * FROM s", [], {
      onResult: (result) => void seen.push(`${String(decodeResult(result).rowCount)} rows`),
      onError: (refused) => void seen.push(refused.message),
    });
    const refused = () => {
      const stats = owner.engine.live?.stats;
      return waiting !== null && stats?.running === 0 && stats.dirty > 0;
    };
    await until(() => seen.length > 0 || refused());
    expect(seen).toEqual(["2000 rows"]);
    expect(waiting).toMatchObject({ refused: null });
    expect(governor.canAdmitNow(0, false)).toBe(false);
    handle.close();
  } finally {
    waiting?.abort();
    held.close();
    await owner.close();
  }
});

it("a run behind a statement that waits gives it the room set aside for its result", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  const { governor } = owner.core.harness;
  let served = null as Grant | null,
    refused: unknown = null,
    setAside = 0;
  try {
    await table(owner.client, 8_000, 1_000);
    const seen: unknown[] = [];
    const handle = owner.client.subscribeLive("SELECT * FROM s ORDER BY id", [], {
      onResult: (result) => void seen.push([...decodeResult(result).tuples()][0]?.[2]),
      onError: (failure) => void seen.push(failure.message),
    });
    await until(() => seen.length === 1 && owner.engine.live?.stats.running === 0);
    const live = () => owner.engine.live?.retainedBytes ?? 0;
    const idle = live();
    // The statement asks between the moment the run takes its room and its first read.
    const open = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = open(...args);
      if (args[0] !== "live") return session;
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        if (setAside === 0) {
          setAside = live() - idle;
          governor
            .admit({
              label: "waits",
              minimumBytes: governor.usableCapacity(false) - (4 << 20),
              spillable: false,
            })
            .then(
              (grant) => (served = grant),
              (error: unknown) => (refused = error),
            );
        }
        return run(...input);
      });
      return session;
    });
    await owner.client.query("UPDATE s SET n = 0 WHERE id = 1");
    await until(() => served !== null || refused !== null);
    expect(refused).toBeNull();
    // More than the statement left free: without that room it could not have been served.
    expect(setAside).toBeGreaterThan(4 << 20);
    served?.close();
    await until(() => seen.length === 2);
    expect(seen).toEqual([1, 0]);
    handle.close();
  } finally {
    served?.close();
    await owner.close();
  }
});

// Sending copies a frame's short buffers, so the wide result has room for a copy of all of it.
it("a result that was sent leaves nothing behind that a query beside it waits for", async () => {
  const owner = await publicOwner({ capBytes: 32 << 20 });
  const { governor } = owner.core.harness;
  try {
    await wide(owner.client, 1_500);
    // The first one asks for nearly all that can be free, once the wide result is there.
    let read: (() => void) | undefined;
    const wideRead = new Promise<void>((resolve) => (read = resolve));
    let asked = 0;
    const open = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = open(...args);
      if (args[0] !== "live") return session;
      if (asked === 0) {
        const { capBytes, reserveBytes, permanentBytes } = governor;
        const minimumBytes = (asked = capBytes - reserveBytes - permanentBytes - (1 << 20));
        const begin = session.begin.bind(session);
        vi.spyOn(session, "begin").mockImplementation(async (...input) => {
          await begin(...input);
          await wideRead;
          (await governor.admit({ label: "nearly all", minimumBytes, spillable: false })).close();
        });
        return session;
      }
      const run = session.run.bind(session);
      vi.spyOn(session, "run").mockImplementation((...input) => {
        const execution = run(...input);
        const next = execution.results.next.bind(execution.results);
        vi.spyOn(execution.results, "next").mockImplementation(async () => {
          const frame = await next();
          if (frame === null) read?.();
          return frame;
        });
        return execution;
      });
      return session;
    });
    const seen: string[] = [];
    const subscribe = (sql: string) =>
      owner.client.subscribeLive(sql, [], {
        onResult: (result) => void seen.push(`${String(decodeResult(result).rowCount)} rows`),
        onError: (error) => void seen.push(error.message),
      });
    const handles = [subscribe("SELECT count(*) AS n FROM w"), subscribe("SELECT * FROM w")];
    await until(() => seen.length === 2);
    expect(seen.sort()).toEqual(["1 rows", "1500 rows"]);
    expect(asked).toBeGreaterThan(20 << 20);
    for (const handle of handles) handle.close();
  } finally {
    await owner.close();
  }
});

it("a result that was refused once has its turn, however many other queries are open", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  const { governor } = owner.core.harness;
  let held = null as Grant | null;
  try {
    // 12 MB, one row in a frame. For live results there are 14.6 MB, less what queries keep.
    await table(owner.client, 200, 60_000);
    let shown = 0;
    // What they keep for good is 1.4 MB: their text, above all.
    const idle = " ".repeat(10_500);
    const others = Array.from({ length: 60 }, (_, at) =>
      owner.client.subscribeLive(
        `SELECT count(*) AS n FROM s WHERE id > ${String(at)}${idle}`,
        [],
        {
          onResult: () => void shown++,
          onError: (error) => expect.unreachable(error.message),
        },
      ),
    );
    await until(() => shown === others.length);
    // Other work takes memory until the first run has failed, with most of the result there.
    const runs = countRuns(owner.engine);
    const before = runs();
    let first = true;
    afterFirstFrame(owner.engine, () => {
      if (!first) return;
      first = false;
      const { capBytes, reserveBytes, usedBytes } = governor;
      held = governor.tryAdmit({
        label: "other work",
        minimumBytes: capBytes - reserveBytes - usedBytes - (10 << 20),
        spillable: false,
      });
    });
    const seen: string[] = [];
    const handle = owner.client.subscribeLive("SELECT * FROM s", [], {
      onResult: (result) => void seen.push(`${String(decodeResult(result).rowCount)} rows`),
      onError: (error) => void seen.push(error.message),
    });
    await until(() => runs() > before + 1 || seen.length > 0);
    expect(held).not.toBeNull();
    held?.close();
    await until(() => seen.length > 0);
    expect(seen).toEqual(["200 rows"]);
    // It ran for nothing at most twice: the first run says what it needs.
    expect(runs() - before).toBeLessThanOrEqual(3);
    handle.close();
    for (const other of others) other.close();
  } finally {
    held?.close();
    await owner.close();
  }
});

it("a result too large for the live share stops there and says what to do", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  try {
    await table(owner.client, 20_000, 1_000);
    const errors: Error[] = [];
    const handle = owner.client.subscribeLive("SELECT * FROM s", [], {
      onResult: () => expect.unreachable("14 MiB hold no 20 MB"),
      onError: (error) => void errors.push(error),
    });
    await until(() => errors.length > 0);
    const [error] = errors as MemoryAdmissionError[];
    expect(error).toMatchObject({ code: "MINNOW_MEMORY_ADMISSION", overCap: true });
    // The rest of its 20 MB are not made only to count them.
    expect(error?.bytes).toBeGreaterThan(error?.capacity ?? 0);
    expect(error?.bytes).toBeLessThan(16_000_000);
    expect(error?.capacity).toBeGreaterThan(13 << 20);
    expect(error?.capacity).toBeLessThanOrEqual(14 << 20);
    expect(error?.message).toContain(String(error?.bytes));
    expect(error?.message).toContain("select fewer rows or columns");
    expect(error?.message).toContain("or raise memoryLimitBytes");
    handle.close();
    await until(() => owner.engine.live?.stats.running === 0);
    // So a result without end is refused like any other.
    const endless = owner.client.subscribeLive(
      "SELECT a.a, b.id FROM s AS a CROSS JOIN s AS b WHERE a.n + b.n > 0",
      [],
      { onResult: () => undefined, onError: (more) => void errors.push(more) },
    );
    await until(() => errors.length > 1);
    expect((errors[1] as MemoryAdmissionError).bytes).toBeLessThan(16_000_000);
    endless.close();
  } finally {
    await owner.close();
  }
});

it("the size in the error of a wide result is more than the room it names", async () => {
  const owner = await publicOwner({ capBytes: 32 << 20 });
  try {
    await wide(owner.client, 15_000);
    const errors: MemoryAdmissionError[] = [];
    const handle = owner.client.subscribeLive("SELECT * FROM w", [], {
      onResult: () => expect.unreachable("7 MiB hold no 9 MB"),
      onError: (error) => void errors.push(error as MemoryAdmissionError),
    });
    await until(() => errors.length > 0);
    expect(errors[0]).toMatchObject({ overCap: true });
    expect(errors[0]?.capacity).toBeGreaterThan(7_200_000);
    expect(errors[0]?.bytes).toBeGreaterThan(errors[0]?.capacity ?? 0);
    expect(errors[0]?.bytes).toBeLessThan(20_000_000);
    handle.close();
  } finally {
    await owner.close();
  }
});

it.each([
  { columns: 3, width: 500, rows: 3_100 },
  { columns: 75, width: 7, rows: 2_000 },
])(
  "a result of $rows rows has the room admitted for it also while its plan uses the last memory",
  async ({ columns, width, rows }) => {
    const owner = await publicOwner({ capBytes: 28 << 20 });
    try {
      const names = Array.from({ length: columns }, (_, at) => `c${String(at)}`);
      const texts = names
        .map((_, at) => `rpad('v' || (i * ${String(at + 1)}), ${String(width)}, 'x')`)
        .join(", ");
      await owner.client.query(
        `CREATE TABLE t (id INTEGER PRIMARY KEY, ${names.map((name) => `${name} TEXT`).join(", ")})`,
      );
      for (let from = 1; from <= rows; from += 250)
        await owner.client.query(
          `INSERT INTO t SELECT i, ${texts} FROM generate_series(${String(from)}, ${String(Math.min(rows, from + 249))}) g(i)`,
        );
      let shown = 0;
      const errors: unknown[] = [];
      const handle = owner.client.subscribeLive(
        `SELECT * FROM t ORDER BY id LIMIT ${String(rows)}`,
        [],
        {
          onResult: (result) => void (shown = result.rows().length),
          onError: (error) => void errors.push(error),
        },
      );
      await until(() => shown > 0 || errors.length > 0);
      expect(errors).toEqual([]);
      expect(shown).toBe(rows);
      expect(owner.engine.live?.stats.runs).toBeLessThanOrEqual(3);
      handle.close();
    } finally {
      await owner.close();
    }
  },
);

it("a query whose result has no room does not run until an acknowledgement makes some", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 });
  try {
    await table(owner.client, 8_000, 1_000);
    const runs = countRuns(owner.engine);
    const seen: string[] = [];
    let hold = false,
      acknowledge: () => void = () => undefined;
    const watch = (name: string, from: number) =>
      owner.client.subscribeLive(`SELECT * FROM s WHERE id > ${String(from)}`, [], {
        onResult: () => {
          seen.push(name);
          return hold ? new Promise((resolve) => (acknowledge = resolve)) : undefined;
        },
        onError: (refused) => expect.unreachable(refused.message),
      });
    const one = watch("one", 1);
    await until(() => seen.length === 1);
    const other = watch("other", 2);
    await until(() => seen.length === 2 && owner.engine.live?.stats.waiting === 0);
    const small: unknown[] = [];
    const little = owner.client.subscribeLive("SELECT n FROM s WHERE id = 1", [], {
      onResult: (result) => void small.push([...decodeResult(result).tuples()][0]?.[0]),
      onError: (refused) => expect.unreachable(refused.message),
    });
    await until(() => small.length === 1);
    hold = true;
    await owner.client.query("UPDATE s SET n = 0 WHERE id = 100");
    await until(() => seen.length === 3);
    // The page has not taken this one: 8 of 14 MiB. The other result needs as much.
    await new Promise((resolve) => setTimeout(resolve, 100));
    const before = runs();
    await owner.client.query("UPDATE s SET n = 5 WHERE id = 1");
    await new Promise((resolve) => setTimeout(resolve, 1_500));
    // Only the small one ran: there is room for its result.
    expect(small).toEqual([1, 5]);
    expect(runs() - before).toBe(1);
    expect(seen).toHaveLength(3);
    acknowledge();
    await until(() => seen.length === 4);
    expect(new Set(seen.slice(2))).toEqual(new Set(["one", "other"]));
    one.close();
    other.close();
    little.close();
  } finally {
    await owner.close();
  }
});

it("a result of nearly the whole live share loads although its run makes small frames", async () => {
  const capBytes = 28 << 20;
  const owner = await publicOwner({ capBytes });
  try {
    // A row takes about 1,130 bytes in full frames: the live share holds 5,680 of them.
    const rows = 5_230;
    const text = (factor: number) => `rpad('v' || (i * ${String(factor)}), 340, 'x')`;
    await owner.client.query("CREATE TABLE t (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT)");
    for (let from = 1; from <= 6_250; from += 500)
      await owner.client.query(
        `INSERT INTO t SELECT i, ${text(1)}, ${text(2)}, ${text(3)}
         FROM generate_series(${String(from)}, ${String(from + 499)}) g(i)`,
      );
    const seen: string[] = [];
    const sql = `SELECT * FROM t ORDER BY id LIMIT ${String(rows)}`;
    const handle = owner.client.subscribeLive(sql, [], {
      onResult: (result) => void seen.push(`${String(decodeResult(result).rowCount)} rows`),
      onError: (error) => void seen.push(error.message),
    });
    await until(() => seen.length > 0);
    expect(seen).toEqual([`${String(rows)} rows`]);
    handle.close();
  } finally {
    await owner.close();
  }
});
