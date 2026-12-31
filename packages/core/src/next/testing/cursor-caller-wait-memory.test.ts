/**
 * Memory a streaming cursor holds while it waits for its caller, and a bulk UPDATE's rows read at
 * once: refused promptly, with the right `overCap`, never left waiting for the abandoned-stream
 * sweep.
 *
 * Law: GOVERNOR-WAIT-POLICY point 5 (next/memory/README.md): a waiting request that no finite
 * holder's release can serve is refused 53200, never left waiting. A cursor whose window of frames
 * is full waits for its caller to take them: nothing running in the owner makes it go on, so what
 * its execution holds (its grants, and what its snapshot keeps from release) is not finite; only
 * the caller reading or closing it frees it (`MemoryGovernor.waitForCaller`). A refusal that fits
 * once that caller acts is transient (`MemoryAdmissionError.overCap` false, `classifyError`
 * retryable: memory-values.ts, docs engine/errors.mdx); one that cannot fit on an otherwise idle
 * database is deterministic (`overCap` true). engine/transactions.mdx and PostgreSQL: statements
 * issued while a cursor is open run without changing what it returns.
 *
 * Scenarios on the production owner (`openOwner`) at a 256 MiB cap:
 * - 21 rows of 5 MiB, `SELECT id, body FROM t` with `frameRows: 1`, and inside the first frame
 *   `UPDATE t SET n = n + 1`: the UPDATE must not wait 45 s for the cursor's grants until the
 *   abandoned-stream sweep fails the cursor with `SessionLostError` (or wait forever when a client
 *   holds its liveness lock). With 60 rows and a second client's `count(*)`, neither may stall.
 * - A full rewrite of an 11 MB table in every frame of an open cursor keeps every rewrite's
 *   retired memtables for the cursor's snapshot (up to 198 MB), which must not be counted as
 *   finite; an unread cursor on a second client must likewise refuse an UPDATE promptly.
 * - 60 rows of 5 MiB beside a live query with a 1 MiB or 5 MiB parameter need all 300 MiB at once
 *   and must report `overCap: true` both beside the live query and after it closes. 45 rows
 *   (225 MiB) must include memtable rows and compare against the cap less reserve and lifetime
 *   holdings.
 * - A statement's metadata minimum (`begin`, step) as well as a commit's preparation must be
 *   refused promptly (`statementWaits`) beside parked cursors: two clients' parked
 *   `SELECT * FROM u ORDER BY id` over 60,000 rows of 5 KB and a third client's 100-row UPDATEs
 *   must not stall on metadata growth.
 *   metadata" under the stall detector). Thirteen parked cursors over 50,000 narrow rows: a 1-row
 *   UPDATE or INSERT waited 29-45 s (the INSERT's wait ended by the sweep failing a cursor with
 *   `SessionLostError`), and forever with the liveness lock held.
 *
 * Limits: the outcome of each statement beside an open cursor (applied or refused) depends on the
 * cap and the engine's sizing; the law is that it settles promptly, typed, and the cursor goes on.
 * Bounds are generous for loaded machines and far below the 30 s sweep. V8 coverage slows the
 * per-character work of the large `repeat()` values several times, so an instrumented run
 * (`MINNOW_COVERAGE_RUN`, vitest.config.ts) gets longer bounds, still below that sweep; every row,
 * count and refusal stays the same, and `test:unit` keeps the tight ones.
 */
import { beforeEach, describe, expect, it } from "vitest";
import { schema } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";
import {
  MiB,
  QUICK_MS,
  LOOP_MS,
  t,
  u,
  NARROW_ROWS,
  sumN,
  TRANSIENT,
  DETERMINISTIC,
  parkRest,
  productionOwner,
  fillWide,
  fillNarrow,
  timed,
  useMemoryWaitHarness,
} from "./cursor-caller-wait.test-support.js";

useMemoryWaitHarness();

// Run the full 300 MiB scenario matrix in production mode (no stall detector, the stricter mode
// where only the governor's own caller-wait refusal can end a wait). A dedicated test below checks
// that the 5 s stall detector also never trips on parked-cursor refusals.
describe("a write beside a cursor that waits for its caller, in production (no stall detector)", () => {
  beforeEach(() => {
    Governor.stallAfterMs = null;
  });

  /**
   * Same-client cursor (with and without liveness lock): the UPDATE inside the first frame cannot fit beside what
   * the cursor holds, which only its caller (the loop awaiting that UPDATE) frees. Refused at once,
   * transient; the cursor reads every row, and the identical UPDATE applies once it has ended.
   */
  it.each([{ liveness: false }, { liveness: true }])(
    "an UPDATE inside a same-client cursor loop over 21 rows of 5 MiB is refused at once (liveness lock held: $liveness)",
    async ({ liveness }) => {
      const opened = await productionOwner();
      try {
        await fillWide(opened.db, 21);
        // A client holding its liveness lock: its streams are exempt from the abandoned-stream
        // sweep, so nothing else could ever have ended the wait.
        if (liveness) opened.port.postMessage({ t: "liveness", held: true });
        const ids: number[] = [];
        let update: { readonly error: unknown; readonly ms: number } | null = null;
        const loop = (async () => {
          for await (const frame of opened.db.cursor<{ id: unknown; body: unknown }>(
            "SELECT id, body FROM t",
            [],
            { frameRows: 1 },
          )) {
            for (const row of frame.rows()) {
              ids.push(Number(row.id));
              expect(String(row.body)).toHaveLength(5 * MiB);
            }
            update ??= await timed("UPDATE", opened.db.execute("UPDATE t SET n = n + 1"));
          }
        })();
        const run = await timed("the cursor loop", loop, LOOP_MS);
        expect(run.error).toBeNull();
        expect(update).not.toBeNull();
        const { error, ms } = update as unknown as { error: unknown; ms: number };
        expect(ms, "the UPDATE took too long").toBeLessThan(QUICK_MS);
        expect(error).toMatchObject(TRANSIENT);
        expect((error as Error).message).toMatch(/open cursors/u);
        expect(classifyError(error)).toMatchObject({ kind: "transient", retryable: true });
        // The cursor read every row, in its snapshot; nothing of the refused UPDATE applied.
        expect([...ids].sort((a, b) => a - b)).toEqual(Array.from({ length: 21 }, (_, i) => i + 1));
        expect(await sumN(opened.db)).toBe(0);
        // Once the cursor has ended, the identical UPDATE fits.
        expect(
          (await timed("UPDATE after", opened.db.execute("UPDATE t SET n = n + 1"))).error,
        ).toBeNull();
        expect(await sumN(opened.db)).toBe(21);
        expect(opened.governor.callerHeldBytes).toBe(0);
      } finally {
        await opened.close();
      }
    },
  );

  /**
   * 60 rows with a second client's read issued while the UPDATE runs: the UPDATE never
   * fits (300 MiB of rows at a 256 MiB cap), so it is refused deterministic, at once; the read is
   * served at once; the cursor reads every row.
   */
  it("an UPDATE of 60 rows of 5 MiB inside the loop, and a second client's count, both settle at once", async () => {
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 60);
      const other = (await opened.connect()).db;
      let frames = 0;
      let outcomes: ReadonlyArray<{ readonly error: unknown; readonly ms: number }> = [];
      const loop = (async () => {
        for await (const frame of opened.db.cursor("SELECT id, body FROM t", [], {
          frameRows: 1,
        })) {
          frames += frame.rows().length;
          if (frames !== 1) continue;
          const update = timed("UPDATE", opened.db.execute("UPDATE t SET n = n + 1"));
          const count = timed(
            "second client's count",
            other.query("SELECT count(*) AS c FROM t").then((result) => {
              expect(result.rows()).toEqual([{ c: 60 }]);
            }),
          );
          outcomes = await Promise.all([update, count]);
        }
      })();
      expect((await timed("the cursor loop", loop, LOOP_MS)).error).toBeNull();
      expect(frames).toBe(60);
      const [update, count] = outcomes;
      expect(update?.ms, "the UPDATE took too long").toBeLessThan(QUICK_MS);
      expect(update?.error).toMatchObject(DETERMINISTIC);
      expect(count?.ms, "the count took too long").toBeLessThan(QUICK_MS);
      expect(count?.error).toBeNull();
      expect(await sumN(opened.db)).toBe(0);
    } finally {
      await opened.close();
    }
  });

  /**
   * A cursor on a second client, opened and left unread. An UPDATE that needs what it
   * holds is refused at once, transient; once that client closes its cursor, the UPDATE applies.
   */
  it("an UPDATE beside a second client's unread cursor is refused at once, and applies once it closes", async () => {
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 21);
      const other = (await opened.connect()).db;
      const rows = other.cursor("SELECT id, body FROM t", [], { frameRows: 1 });
      const cursor = rows[Symbol.asyncIterator]();
      expect((await cursor.next()).done).toBe(false);
      // Until its window is full and it waits for its caller.
      const deadline = performance.now() + QUICK_MS;
      while (opened.governor.callerHeldBytes === 0 && performance.now() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 5));
      expect(opened.governor.callerHeldBytes).toBeGreaterThan(0);
      const update = await timed("UPDATE", opened.db.execute("UPDATE t SET n = n + 1"));
      expect(update.ms, "the UPDATE took too long").toBeLessThan(QUICK_MS);
      expect(update.error).toMatchObject(TRANSIENT);
      await cursor.return?.();
      expect(
        (await timed("UPDATE after", opened.db.execute("UPDATE t SET n = n + 1"))).error,
      ).toBeNull();
      expect(await sumN(opened.db)).toBe(21);
    } finally {
      await opened.close();
    }
  });
});

/**
 * A full rewrite of an 11 MB table in every frame of an open same-client cursor. Every
 * rewrite's retired memtables stay for the cursor's snapshot until it ends; once they fill the
 * cap, each rewrite is refused at once, transient, and the cursor reads its whole snapshot.
 */
it("a full rewrite in every frame of an open cursor settles at once each time, and the cursor finishes", async () => {
  Governor.stallAfterMs = 5_000;
  const opened = await productionOwner();
  try {
    await fillNarrow(opened.db);
    let rows = 0,
      applied = 0,
      refused = 0,
      slowest = 0;
    const errors: unknown[] = [];
    const loop = (async () => {
      for await (const frame of opened.db.cursor<{ id: unknown; v: unknown }>(
        "SELECT id, v, note FROM u ORDER BY id",
        [],
        { frameRows: 1000 },
      )) {
        for (const row of frame.rows()) {
          // Its snapshot: every row as it was when the cursor opened.
          expect(Number(row.v)).toBe(0);
          rows++;
        }
        const { error, ms } = await timed("rewrite", opened.db.execute("UPDATE u SET v = v + 1"));
        slowest = Math.max(slowest, ms);
        if (error === null) applied++;
        else {
          refused++;
          errors.push(error);
        }
      }
    })();
    expect((await timed("the cursor loop", loop, LOOP_MS)).error).toBeNull();
    expect(rows).toBe(NARROW_ROWS);
    expect(slowest, "a rewrite took too long").toBeLessThan(QUICK_MS);
    // Every refusal is typed and transient: the cursor's end frees what blocked it.
    for (const error of errors) expect(error).toMatchObject(TRANSIENT);
    expect(applied).toBeGreaterThan(0);
    const v = (await opened.db.query("SELECT min(v) AS lo, max(v) AS hi FROM u")).rows()[0];
    expect(v).toEqual({ lo: applied, hi: applied });
    if (process.env.MINNOW_TRACE_WAIT === "1")
      console.log(`rewrites applied ${String(applied)}, refused ${String(refused)}`);
  } finally {
    await opened.close();
  }
});

/**
 * A slow reader on a second client and a writer rewriting the table it reads. Each
 * rewrite settles at once, applied or refused (transient); the reader reads its whole snapshot.
 * The reader takes its first frame, then reads nothing until the writer has rewritten the table
 * `PAUSE_REWRITES` times, however long this machine needs for that, then reads on slowly. The pause
 * ends early only once one rewrite is over its bound: the law is broken then, and a rewrite that
 * waits for the reader must still settle, to fail on it. Every rewrite keeps the old
 * rows the reader's snapshot needs, so within that pause the writer reaches the cap beside a cursor
 * waiting for its caller: before the fix it waited for the reader (the stall detector's 5 s, or
 * until the pause ended). The writer starts only once the reader has its first frame: before that
 * the reader's own engine work runs (it sizes its read over the writer's memtables), a writer may
 * wait for running work, and under load that alone took up to 19 s.
 */
it("a writer beside a slow second-client reader never waits for that reader", async () => {
  Governor.stallAfterMs = 5_000;
  const PAUSE_REWRITES = 30;
  const opened = await productionOwner();
  try {
    await fillNarrow(opened.db);
    const second = await opened.connect();
    const other = second.db;
    // On a slow machine the rewrites take longer than the abandoned-stream sweep's 30 s; a client
    // that holds its liveness lock, as a browser tab does, is exempt from it.
    second.port.postMessage({ t: "liveness", held: true });
    let read = 0,
      rewrites = 0,
      rewriteStarted = Infinity;
    let first: () => void = () => undefined;
    const firstFrame = new Promise<void>((resolve) => (first = resolve));
    const reader = (async () => {
      for await (const frame of other.cursor<{ v: unknown }>(
        "SELECT id, v, note FROM u ORDER BY id",
        [],
        { frameRows: 1000 },
      )) {
        for (const row of frame.rows()) expect(Number(row.v)).toBe(0);
        const firstOne = read === 0;
        read += frame.rows().length;
        first();
        if (firstOne) {
          while (rewrites < PAUSE_REWRITES && performance.now() - rewriteStarted < QUICK_MS)
            await new Promise((resolve) => setTimeout(resolve, 20));
        } else await new Promise((resolve) => setTimeout(resolve, 50));
      }
    })();
    let applied = 0,
      slowest = 0;
    const done = { reader: false };
    void reader.finally(() => {
      done.reader = true;
      first();
    });
    await firstFrame;
    while (!done.reader) {
      rewriteStarted = performance.now();
      const { error, ms } = await timed("rewrite", opened.db.execute("UPDATE u SET v = v + 1"));
      rewrites++;
      slowest = Math.max(slowest, ms);
      if (error === null) applied++;
      else expect(error).toMatchObject(TRANSIENT);
    }
    expect((await timed("the reader", reader, LOOP_MS)).error).toBeNull();
    expect(read).toBe(NARROW_ROWS);
    expect(slowest, "a rewrite waited for the reader").toBeLessThan(QUICK_MS);
    expect(rewrites).toBeGreaterThanOrEqual(PAUSE_REWRITES);
    expect(applied).toBeGreaterThan(0);
  } finally {
    await opened.close();
  }
});

/**
 * A bulk UPDATE beside a live query that keeps a parameter. 30, 45 and 60 rows of 5 MiB
 * never fit at the cap: deterministic, beside the live query and after it closes. 30 rows: the
 * UPDATE's new versions and the rows it read need more than the cap at once (the memtable step).
 * 45 and 60: the row read alone needs every value at once (225 and 300 MiB; the cap admits 224 MiB
 * less what is held for good). 21 rows fit once the live query closes: transient beside it, then
 * applied.
 */
describe.each([
  { rows: 60, parameter: 1 * MiB, fits: false },
  { rows: 60, parameter: 5 * MiB, fits: false },
  { rows: 45, parameter: 1 * MiB, fits: false },
  { rows: 45, parameter: 5 * MiB, fits: false },
  { rows: 44, parameter: 1 * MiB, fits: false },
  { rows: 43, parameter: 1 * MiB, fits: false },
  { rows: 42, parameter: 5 * MiB, fits: false },
  { rows: 30, parameter: 1 * MiB, fits: false },
  { rows: 30, parameter: 5 * MiB, fits: false },
  { rows: 21, parameter: 5 * MiB, fits: true },
])(
  "a bulk UPDATE of $rows rows of 5 MiB beside a live query with a $parameter-byte parameter",
  ({ rows, parameter, fits }) => {
    it(`is refused ${fits ? "transient, and applies once it closes" : "deterministic, before and after it closes"}`, async () => {
      Governor.stallAfterMs = null;
      const opened = await productionOwner();
      try {
        await fillWide(opened.db, rows);
        const store = opened.db.liveQuery("SELECT length($1) AS l", [
          "x".repeat(parameter),
        ] as never);
        await new Promise<void>((resolve) => {
          const stop = store.subscribe(() => {
            if (store.getSnapshot().status === "ready") resolve();
          });
          void stop;
          if (store.getSnapshot().status === "ready") resolve();
        });
        let closed = false;
        try {
          expect(store.getSnapshot().rows).toEqual([{ l: parameter }]);
          const beside = await timed("UPDATE beside", opened.db.execute("UPDATE t SET n = n + 1"));
          expect(beside.ms, "the refusal took too long").toBeLessThan(QUICK_MS);
          expect(beside.error).toMatchObject(fits ? TRANSIENT : DETERMINISTIC);
          expect(classifyError(beside.error)).toMatchObject({ retryable: fits });
          await store.close();
          closed = true;
          const after = await timed("UPDATE after", opened.db.execute("UPDATE t SET n = n + 1"));
          if (fits) {
            expect(after.error).toBeNull();
            expect(await sumN(opened.db)).toBe(rows);
          } else {
            expect(after.error).toMatchObject(DETERMINISTIC);
            expect(await sumN(opened.db)).toBe(0);
          }
        } finally {
          if (!closed) await store.close();
        }
      } finally {
        await opened.close();
      }
    });
  },
);

/** Polls until the governor counts more held for parked work than `before`. */
async function parkedBeyond(governor: Governor, before: number) {
  const deadline = performance.now() + QUICK_MS;
  while (governor.callerHeldBytes <= before && performance.now() < deadline)
    await new Promise((resolve) => setTimeout(resolve, 5));
  expect(governor.callerHeldBytes).toBeGreaterThan(before);
}

/**
 * Two-client parked sorts: two clients each park one `SELECT * FROM u ORDER BY id` over
 * 60,000 rows of 5 KB (each sorts, and holds memory while it waits for its caller), and a
 * third client runs 100-row UPDATEs. Each settles at once, under the stall detector: the first is
 * refused at its commit's preparation, the next ones at their metadata minimum.
 * Refused transient, naming open cursors; the cursors read on, and once they close the UPDATE
 * applies.
 */
it("100-row UPDATEs beside two other clients' parked wide cursors settle at once, and apply once they close", async () => {
  Governor.stallAfterMs = 5_000;
  const opened = await productionOwner();
  try {
    await opened.db.migrate(schema([u]));
    await opened.db.execute(
      "INSERT INTO u SELECT g, 0, repeat(md5(g::text), 156) FROM generate_series(1, 60000) g",
    );
    const cursors: Array<AsyncIterator<unknown>> = [];
    for (let i = 0; i < 2; i++) {
      const before = opened.governor.callerHeldBytes;
      const reader = (await opened.connect()).db;
      const cursor = reader.cursor("SELECT * FROM u ORDER BY id")[Symbol.asyncIterator]();
      expect((await cursor.next()).done).toBe(false);
      await parkedBeyond(opened.governor, before);
      cursors.push(cursor);
    }
    const writer = (await opened.connect()).db;
    const rest = await parkRest(opened.governor);
    for (let k = 0; k < 4; k++) {
      const update = await timed(
        "UPDATE",
        writer.execute(
          `UPDATE u SET v = v + 1 WHERE id > ${String(k * 100)} AND id <= ${String(k * 100 + 100)}`,
        ),
      );
      expect(update.ms, `UPDATE ${String(k)} took too long`).toBeLessThan(2_000);
      expect(update.error).toMatchObject(TRANSIENT);
      expect((update.error as Error).message).toMatch(/open cursors/u);
    }
    rest();
    for (const cursor of cursors) {
      const next = await timed("cursor read", cursor.next());
      expect(next.error).toBeNull();
      await cursor.return?.();
    }
    expect(
      (await timed("UPDATE after", writer.execute("UPDATE u SET v = v + 1 WHERE id <= 100"))).error,
    ).toBeNull();
    const v = (await writer.query("SELECT sum(v) AS s FROM u")).rows()[0] as { s: unknown };
    expect(Number(v.s)).toBe(100);
  } finally {
    await opened.close();
  }
});

/**
 * Many-cursor form: clients park a default cursor over 50,000 narrow rows until one
 * is refused (they keep the cap), then a 1-row UPDATE or INSERT. It settles at once, refused
 * transient, naming open cursors, with and without the liveness lock (which exempts the cursors
 * from the abandoned-stream sweep, so nothing else could end the wait); every cursor reads on.
 */
describe.each([
  { statement: "UPDATE u SET v = v + 1 WHERE id = 1", liveness: false },
  { statement: "INSERT INTO u VALUES (50001, 0, 'x')", liveness: false },
  { statement: "UPDATE u SET v = v + 1 WHERE id = 1", liveness: true },
  { statement: "INSERT INTO u VALUES (50001, 0, 'x')", liveness: true },
])(
  "$statement beside parked cursors that fill the cap (liveness lock held: $liveness)",
  ({ statement, liveness }) => {
    it("settles at once, and every cursor reads on", async () => {
      Governor.stallAfterMs = null;
      const opened = await productionOwner();
      try {
        await fillNarrow(opened.db);
        const cursors: Array<AsyncIterator<unknown>> = [];
        let refused: unknown = null;
        for (let i = 0; i < 64 && refused === null; i++) {
          const before = opened.governor.callerHeldBytes;
          const reader = await opened.connect();
          if (liveness) reader.port.postMessage({ t: "liveness", held: true });
          const cursor = reader.db.cursor("SELECT * FROM u ORDER BY id")[Symbol.asyncIterator]();
          const first = await timed("cursor open", cursor.next());
          if (first.error !== null) {
            refused = first.error;
            break;
          }
          await parkedBeyond(opened.governor, before);
          cursors.push(cursor);
        }
        // The cap is full of cursors waiting for their callers: the last one is refused.
        expect(refused).toMatchObject(TRANSIENT);
        expect(cursors.length).toBeGreaterThan(1);
        const writer = await opened.connect();
        if (liveness) writer.port.postMessage({ t: "liveness", held: true });
        const rest = await parkRest(opened.governor);
        const write = await timed("write", writer.db.execute(statement));
        expect(write.ms, "the write took too long").toBeLessThan(QUICK_MS);
        expect(write.error).toMatchObject(TRANSIENT);
        expect((write.error as Error).message).toMatch(/open cursors/u);
        expect(classifyError(write.error)).toMatchObject({ kind: "transient", retryable: true });
        rest();
        for (const cursor of cursors) {
          const next = await timed("cursor read", cursor.next());
          expect(next.error).toBeNull();
          await cursor.return?.();
        }
        expect((await timed("write after", writer.db.execute(statement))).error).toBeNull();
      } finally {
        await opened.close();
      }
    });
  },
);

describe("large-column UPDATE and DELETE size sweep beside live queries and cursors", () => {
  // KnownReadBytes.total / totalFor must stay a strict lower bound across all segment counts and
  // row widths: every statement that succeeds once contention closes must report overCap: false
  // (retryable) beside live queries or parked cursors, while statements whose known working set
  // exceeds the usable cap report overCap: true both beside contention and idle. UPDATE SET n = n + 1
  // leaves `body` unassigned so TableWriter.#update reads old `body` via readRowColumns and carries
  // it into the staged new row (2x working set per row).
  it.each([
    {
      label: "10 x 10.5 MiB (210 MiB working set) @ 256 MiB UPDATE SET n = n + 1",
      cap: undefined,
      rowSizes: Array<number>(10).fill(Math.round(10.5 * MiB)),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      label:
        "4 x 25 MiB (200 MiB working set) @ 256 MiB UPDATE SET n = n + 1 beside 3 live queries",
      cap: undefined,
      rowSizes: Array<number>(4).fill(25 * MiB),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 3,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      // With readRowColumns() pre-charging its output FlatVector plus <= 1 MiB streaming part
      // (beside the trailing unflushed memtable chunk) and doubling unchanged `body`,
      // 43 x 2.5 + 1 x 1.5 MiB (218 MiB working set) fits idle and is transient beside a 5 MiB
      // live query, while 44 x 2.5 + 1 x 1.5 MiB (223 MiB working set) exceeds admits.
      label: "43 x 2.5 MiB + 1 x 1.5 MiB (218 MiB working set) @ 256 MiB UPDATE SET n = n + 1",
      cap: undefined,
      rowSizes: [...Array<number>(43).fill(Math.round(2.5 * MiB)), Math.round(1.5 * MiB)],
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      label: "44 x 2.5 MiB + 1 x 1.5 MiB (223 MiB working set) @ 256 MiB UPDATE SET n = n + 1",
      cap: undefined,
      rowSizes: [...Array<number>(44).fill(Math.round(2.5 * MiB)), Math.round(1.5 * MiB)],
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "44 x 2.5 MiB (220 MiB working set) @ 256 MiB UPDATE SET n = n + 1 (1 MiB live)",
      cap: undefined,
      rowSizes: Array<number>(44).fill(Math.round(2.5 * MiB)),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 1 * MiB,
      fits: false,
    },
    {
      label: "44 x 2.5 MiB (220 MiB working set) @ 256 MiB UPDATE SET n = n + 1 (5 MiB live)",
      cap: undefined,
      rowSizes: Array<number>(44).fill(Math.round(2.5 * MiB)),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "5 x 22 MiB (220 MiB working set) @ 256 MiB UPDATE SET n = n + 1",
      cap: undefined,
      rowSizes: Array<number>(5).fill(22 * MiB),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "45 x 2.5 MiB (225 MiB working set) @ 256 MiB UPDATE SET n = n + 1",
      cap: undefined,
      rowSizes: Array<number>(45).fill(Math.round(2.5 * MiB)),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "44 x 5 MiB @ 256 MiB UPDATE SET n = n + 1 (unchanged large column doubled)",
      cap: undefined,
      rowSizes: Array<number>(44).fill(5 * MiB),
      sql: "UPDATE t SET n = n + 1",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
  ])("$label (fits: $fits)", async ({ cap, rowSizes, sql, liveCount, liveBytes, fits }) => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(cap);
    try {
      await opened.db.migrate(schema([t]));
      for (let i = 0; i < rowSizes.length; i++) {
        const size = rowSizes[i] ?? 0;
        await opened.db.insert("t", [{ id: i + 1, n: 0, body: String(i % 10).repeat(size) }]);
      }
      const stores: Array<{ close(): Promise<void> }> = [];
      for (let k = 0; k < liveCount; k++) {
        const client = (await opened.connect()).db;
        const store = client.liveQuery("SELECT length($1) AS l", ["x".repeat(liveBytes)] as never);
        await new Promise<void>((resolve) => {
          store.subscribe(() => {
            if (store.getSnapshot().status === "ready") resolve();
          });
          if (store.getSnapshot().status === "ready") resolve();
        });
        stores.push(store);
      }
      let closed = false;
      try {
        const beside = await timed("stmt beside", opened.db.execute(sql));
        expect(beside.ms).toBeLessThan(QUICK_MS);
        expect(beside.error).toMatchObject(fits ? TRANSIENT : DETERMINISTIC);
        expect(classifyError(beside.error)).toMatchObject({ retryable: fits });
        for (const store of stores) await store.close();
        closed = true;
        const after = await timed("stmt after", opened.db.execute(sql));
        if (fits) expect(after.error).toBeNull();
        else expect(after.error).toMatchObject(DETERMINISTIC);
      } finally {
        if (!closed) for (const store of stores) await store.close();
      }
    } finally {
      await opened.close();
    }
  });

  // A DELETE writes none of the columns, and holds none of them for its writes: whether it reads
  // the wide one or not, it runs beside the live query at sizes the UPDATEs above are refused at.
  it.each([
    { rows: 10, mib: 21 },
    { rows: 44, mib: 5 },
    { rows: 45, mib: 5 },
  ])("$rows x $mib MiB @ 256 MiB DELETE runs beside a live query", async (shape) => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= shape.rows; id++)
        await opened.db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(shape.mib * MiB) }]);
      const store = (await opened.connect()).db.liveQuery("SELECT length($1) AS l", [
        "x".repeat(5 * MiB),
      ] as never);
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      for (const sql of ["DELETE FROM t WHERE length(body) > 0 AND id % 2 = 0", "DELETE FROM t"]) {
        const beside = await timed(sql, opened.db.execute(sql));
        expect(beside.error, sql).toBeNull();
        expect(beside.ms, sql).toBeLessThan(QUICK_MS);
      }
      expect((await opened.db.query("SELECT id FROM t")).rows()).toEqual([]);
      await store.close();
    } finally {
      await opened.close();
    }
  });

  it("1 x 45..54 MiB working set reopened at 64 MiB matches idle feasibility beside a 5 MiB live query", async () => {
    // Pre-charged readRowColumns(): UPDATE SET n = n + 1 leaves `body` unassigned (2x working set
    // for `mib / 2` MiB body, charging exact output FlatVector + staged copy + <= 1 MiB streaming
    // part), so 45/49/50 MiB stay transient and succeed after close while 51..54 MiB report
    // overCap: true both beside the live query and idle.
    Governor.stallAfterMs = null;
    for (const { mib, fits } of [
      { mib: 45, fits: true },
      { mib: 49, fits: true },
      { mib: 50, fits: true },
      { mib: 51, fits: false },
      { mib: 52, fits: false },
      { mib: 53, fits: false },
      { mib: 54, fits: false },
    ]) {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 256 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(Math.round((mib / 2) * MiB)) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const closers: Array<() => void> = [];
      const connect = async () => {
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        closers.push(() => {
          proto.close();
          ch.port1.close();
          ch.port2.close();
        });
        return new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      };
      try {
        const db = await connect();
        const liveClient = await connect();
        const store = liveClient.liveQuery("SELECT length($1) AS l", [
          "x".repeat(5 * MiB),
        ] as never);
        await new Promise<void>((resolve) => {
          store.subscribe(() => {
            if (store.getSnapshot().status === "ready") resolve();
          });
          if (store.getSnapshot().status === "ready") resolve();
        });
        let closed = false;
        try {
          const beside = await timed(
            `1x${String(mib)} beside`,
            db.execute("UPDATE t SET n = n + 1"),
          );
          expect(beside.error, `${String(mib)} MiB beside`).toMatchObject(
            fits ? TRANSIENT : DETERMINISTIC,
          );
          expect(classifyError(beside.error), `${String(mib)} MiB beside`).toMatchObject({
            retryable: fits,
          });
          await store.close();
          closed = true;
          const after = await timed(`1x${String(mib)} after`, db.execute("UPDATE t SET n = n + 1"));
          if (fits) expect(after.error, `${String(mib)} MiB after`).toBeNull();
          else expect(after.error, `${String(mib)} MiB after`).toMatchObject(DETERMINISTIC);
        } finally {
          if (!closed) await store.close();
        }
      } finally {
        for (const close of closers) close();
        await owner.close();
      }
    }
  });

  it("23 x 5 MiB (230 MiB working set) UPDATE SET n = n + 1 stays overCap: true before and after an unrelated SELECT", async () => {
    // Warming PageCache with a SELECT must not let a 230 MiB row-update working set
    // bypass the 256 MiB cap or turn a deterministic overCap: true refusal into a success.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 23);
      const before = await timed("before SELECT", opened.db.execute("UPDATE t SET n = n + 1"));
      expect(before.error).toMatchObject(DETERMINISTIC);
      const sel = await timed(
        "SELECT warm",
        opened.db.query("SELECT count(*) AS c, max(length(body)) AS m FROM t"),
      );
      expect(sel.error).toBeNull();
      const after = await timed("after SELECT", opened.db.execute("UPDATE t SET n = n + 1"));
      expect(after.error).toMatchObject(DETERMINISTIC);
    } finally {
      await opened.close();
    }
  });

  it("10 x 10.5 MiB (210 MiB working set) UPDATE SET n = n + 1 inside a same-client cursor loop is transient and succeeds after the loop", async () => {
    // #admitBeside must classify no-progress refusals beside parked cursors as transient
    // (overCap: false) when closing the cursor can free enough memory, matching agents.mdx.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= 10; id++)
        await opened.db.insert("t", [
          { id, n: 0, body: String(id % 10).repeat(Math.round(10.5 * MiB)) },
        ]);
      let inside: { readonly error: unknown; readonly ms: number } | null = null;
      let frames = 0;
      for await (const frame of opened.db.cursor("SELECT id, body FROM t", [], { frameRows: 1 })) {
        void frame;
        if (++frames === 1) {
          inside = await timed("inside cursor", opened.db.execute("UPDATE t SET n = n + 1"));
        }
      }
      expect(frames).toBe(10);
      expect(inside?.error).toMatchObject(TRANSIENT);
      expect(classifyError(inside?.error)).toMatchObject({ retryable: true });
      expect(
        (await timed("after cursor", opened.db.execute("UPDATE t SET n = n + 1"))).error,
      ).toBeNull();
    } finally {
      await opened.close();
    }
  });

  it("overwriting wide `body` directly (UPDATE SET body = NULL) now succeeds without reading old `body`", async () => {
    // Selective old-row reads skip reading columns overwritten by the UPDATE, so statements
    // that previously refused on 45 x 5 MiB @ 256 MiB or inside a 10 x 21 MiB cursor loop now
    // succeed cleanly.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 45);
      const client = (await opened.connect()).db;
      const store = client.liveQuery("SELECT length($1) AS l", ["x".repeat(5 * MiB)] as never);
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      try {
        const res = await timed(
          "45 x 5 MiB UPDATE SET body = NULL",
          opened.db.execute("UPDATE t SET body = NULL"),
        );
        expect(res.error).toBeNull();
        expect(res.ms).toBeLessThan(QUICK_MS);
        const rows = (
          await opened.db.query("SELECT count(body) AS c, count(*) AS n FROM t")
        ).rows();
        expect(rows).toEqual([{ c: 0, n: 45 }]);
      } finally {
        await store.close();
      }
    } finally {
      await opened.close();
    }
  });

  it("refuses a same-client cursor UPDATE promptly with the 5 s stall detector enabled too", async () => {
    Governor.stallAfterMs = 5_000;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 21);
      let update: { readonly error: unknown; readonly ms: number } | null = null;
      for await (const frame of opened.db.cursor("SELECT id, body FROM t", [], { frameRows: 1 })) {
        void frame;
        update ??= await timed("UPDATE", opened.db.execute("UPDATE t SET n = n + 1"));
      }
      expect(update?.ms).toBeLessThan(QUICK_MS);
      expect(update?.error).toMatchObject(TRANSIENT);
      expect((update?.error as Error).message).toMatch(/open cursors/u);
    } finally {
      await opened.close();
    }
  });
});
