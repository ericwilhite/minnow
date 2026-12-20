/**
 * Memory a streaming cursor holds while it waits for its caller, and a bulk UPDATE's rows read at
 * once: refused promptly, with the right `overCap`, never left waiting for the abandoned-stream
 * sweep (final triad audit: Astra High P1 and P2, Fable High P3, Neon High P3).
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
 * The defects, each on the production owner (`openOwner`) at the default 256 MiB cap:
 * - Astra P1: 21 rows of 5 MiB, `SELECT id, body FROM t` with `frameRows: 1`, and inside the
 *   first frame `UPDATE t SET n = n + 1`: the UPDATE waited 45 s for the cursor's grants (the
 *   governor counted them as running work), until the sweep failed the cursor with
 *   `SessionLostError`. With 60 rows and a second client's `count(*)`, both waited 45 s. A client
 *   holding its liveness lock is exempt from the sweep: forever.
 * - Fable P3: a full rewrite of an 11 MB table in every frame of an open cursor waited 37 s from
 *   frame 30 (the cursor's snapshot kept every rewrite's retired memtables, 198 MB, which the
 *   order counted as finite), then the cursor failed; an unread cursor on a second client stalled
 *   an UPDATE the same way.
 * - Astra P2 (with Neon P3's unclamped room): 60 rows of 5 MiB beside a live query with a 1 MiB or
 *   5 MiB parameter were refused `overCap: false`, judged on the next 1 MiB page of a read that
 *   needs all 300 MiB at once; once the live query closed, `overCap: true`. Then 45 rows (225 MiB):
 *   the read knew only the 44 stored rows' values, not the one still in a memtable, and compared
 *   them with the cap less the reserve, not less the lifetime holdings too.
 * - Fable P1: only a commit's preparation was holder growth the governor refuses beside parked
 *   cursors (`statementWaits`); a statement's metadata minimum (its `begin`, its step) waited for
 *   them. Two clients' parked `SELECT * FROM u ORDER BY id` over 60,000 rows of 5 KB, and a third
 *   client's 100-row UPDATEs: the second waited 43 s (`GovernorStallError` "complete grow write path
 *   metadata" under the stall detector). Thirteen parked cursors over 50,000 narrow rows: a 1-row
 *   UPDATE or INSERT waited 29-45 s (the INSERT's wait ended by the sweep failing a cursor with
 *   `SessionLostError`), and forever with the liveness lock held.
 *
 * Limits: the outcome of each statement beside an open cursor (applied or refused) depends on the
 * cap and the engine's sizing; the law is that it settles promptly, typed, and the cursor goes on.
 * Bounds are generous for loaded machines and far below the 30 s sweep.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { Governor } from "../memory/governor.js";
import { classifyError } from "../owner/classify-error.js";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { openOwner } from "../owner/native-boot.js";
import { MemoryBackend } from "../storage/memory-store.js";

vi.setConfig({ testTimeout: 300_000 });

const MiB = 1 << 20;
/** One statement settles within this (the sweep it used to wait for is 30 s). */
const QUICK_MS = 5_000;
/** Hang guard for one statement: it fails a stall without waiting for the test timeout. */
const STATEMENT_MS = 40_000;
/** Hang guard for a whole cursor loop. Generous: a loaded machine runs it several times slower. */
const LOOP_MS = 200_000;

const t = table(
  "t",
  { id: column.integer(), n: column.integer().nullable(), body: column.text().nullable() },
  { primaryKey: ["id"] },
);
const u = table(
  "u",
  { id: column.integer(), v: column.integer(), note: column.text().nullable() },
  { primaryKey: ["id"] },
);

let previousStall: number | null = null;
beforeEach(() => {
  previousStall = Governor.stallAfterMs;
});
afterEach(() => {
  Governor.stallAfterMs = previousStall;
});

type Db = MinnowDatabaseClient;

/** The production owner over a memory backend, and clients over real ports (tabs). */
async function productionOwner(memoryLimitBytes?: number) {
  const owner = await openOwner({
    backend: new MemoryBackend(),
    ...(memoryLimitBytes === undefined ? {} : { memoryLimitBytes }),
  });
  const closers: Array<() => void> = [];
  const connect = async () => {
    const channel = new MessageChannel();
    owner.accept(channel.port2);
    const protocol = new ProtocolClient();
    await protocol.connect(channel.port1);
    closers.push(() => {
      protocol.close();
      channel.port1.close();
      channel.port2.close();
    });
    return {
      db: new MinnowDatabaseClient(protocol, { ready: Promise.resolve() }),
      port: channel.port1,
    };
  };
  const first = await connect();
  const governor = owner.governor;
  if (!(governor instanceof Governor)) throw new Error("expected the owner's Governor");
  return {
    owner,
    governor,
    db: first.db,
    port: first.port,
    connect,
    async close() {
      for (const close of closers) close();
      await owner.close();
    },
  };
}

/** `rows` rows of 5 MiB in `t`. */
async function fillWide(db: Db, rows: number) {
  await db.migrate(schema([t]));
  for (let id = 1; id <= rows; id++)
    await db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(5 * MiB) }]);
}

/** 50,000 rows of about 230 bytes in `u`: about 11 MB, far over a cursor's 2 MiB window. */
const NARROW_ROWS = 50_000;
async function fillNarrow(db: Db) {
  await db.migrate(schema([u]));
  await db.execute(
    `INSERT INTO u SELECT g, 0, repeat('n', 220) || g FROM generate_series(1, ${String(NARROW_ROWS)}) g`,
  );
}

/** Settles `work` and how long it took, or says it did not settle within `ms`. */
async function timed(
  label: string,
  work: Promise<unknown>,
  ms = STATEMENT_MS,
): Promise<{ readonly error: unknown; readonly ms: number }> {
  const started = performance.now();
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const error = await Promise.race([
      work.then(
        () => null,
        (error: unknown) => error,
      ),
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`${label} did not settle within ${String(ms)} ms`));
        }, ms);
      }),
    ]);
    return { error, ms: performance.now() - started };
  } finally {
    clearTimeout(timer);
  }
}

const sumN = async (db: Db) =>
  Number(((await db.query("SELECT sum(n) AS s FROM t")).rows()[0] as { s: unknown }).s);

const TRANSIENT = {
  name: "MemoryAdmissionError",
  code: "MINNOW_MEMORY_ADMISSION",
  sqlState: "53200",
  overCap: false,
} as const;
const DETERMINISTIC = { ...TRANSIENT, overCap: true } as const;

describe.each([
  { mode: "with the stall detector on", stallAfterMs: 5_000 },
  { mode: "in production (no stall detector)", stallAfterMs: null },
])("a write beside a cursor that waits for its caller, $mode", ({ stallAfterMs }) => {
  beforeEach(() => {
    Governor.stallAfterMs = stallAfterMs;
  });

  /**
   * Astra P1, and the liveness-lock form: the UPDATE inside the first frame cannot fit beside what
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
   * Astra P1 with 60 rows and a second client's read issued while the UPDATE runs: the UPDATE never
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
   * Fable P3: a cursor on a second client, opened and left unread. An UPDATE that needs what it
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
 * Fable P3: a full rewrite of an 11 MB table in every frame of an open same-client cursor. Every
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
 * Fable P3: a slow reader on a second client and a writer rewriting the table it reads. Each
 * rewrite settles at once, applied or refused (transient); the reader reads its whole snapshot.
 * The reader takes its first frame, then reads nothing while the writer rewrites the table
 * `PAUSE_REWRITES` times (at most `PAUSE_MS`), then reads on slowly. Every rewrite keeps the old
 * rows the reader's snapshot needs, so within that pause the writer reaches the cap beside a cursor
 * waiting for its caller: before the fix it waited for the reader (the stall detector's 5 s, or
 * until the pause ended). The writer starts only once the reader has its first frame: before that
 * the reader's own engine work runs (it sizes its read over the writer's memtables), a writer may
 * wait for running work, and under load that alone took up to 19 s.
 */
it("a writer beside a slow second-client reader never waits for that reader", async () => {
  Governor.stallAfterMs = 5_000;
  const PAUSE_REWRITES = 30;
  const PAUSE_MS = 10_000;
  const opened = await productionOwner();
  try {
    await fillNarrow(opened.db);
    const other = (await opened.connect()).db;
    let read = 0,
      rewrites = 0;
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
          const until = performance.now() + PAUSE_MS;
          while (rewrites < PAUSE_REWRITES && performance.now() < until)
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
 * Astra P2: a bulk UPDATE beside a live query that keeps a parameter. 30, 45 and 60 rows of 5 MiB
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
 * Fable P1, the two-client form: two clients each park one `SELECT * FROM u ORDER BY id` over
 * 60,000 rows of 5 KB (each sorts and holds about 120 MB while it waits for its caller), and a
 * third client runs 100-row UPDATEs. Each settles at once, under the stall detector: the first is
 * refused at its commit's preparation, the next ones at their metadata minimum (which waited 43 s).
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
 * Fable P1, the many-cursor form: 13 clients park a default cursor over 50,000 narrow rows (a 14th
 * is refused: they keep the cap), then a 1-row UPDATE or INSERT. It settles at once, refused
 * transient, naming open cursors, with and without the liveness lock (which exempts the cursors
 * from the abandoned-stream sweep, so nothing else could end the wait); every cursor reads on.
 */
describe.each([
  { statement: "UPDATE u SET v = v + 1 WHERE id = 1", liveness: false },
  { statement: "INSERT INTO u VALUES (50001, 0, 'x')", liveness: false },
  { statement: "UPDATE u SET v = v + 1 WHERE id = 1", liveness: true },
  { statement: "INSERT INTO u VALUES (50001, 0, 'x')", liveness: true },
])(
  "$statement beside 13 parked cursors (liveness lock held: $liveness)",
  ({ statement, liveness }) => {
    it("settles at once, and every cursor reads on", async () => {
      Governor.stallAfterMs = null;
      const opened = await productionOwner();
      try {
        await fillNarrow(opened.db);
        const cursors: Array<AsyncIterator<unknown>> = [];
        let refused: unknown = null;
        for (let i = 0; i < 14 && refused === null; i++) {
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
        const write = await timed("write", writer.db.execute(statement));
        expect(write.ms, "the write took too long").toBeLessThan(QUICK_MS);
        expect(write.error).toMatchObject(TRANSIENT);
        expect((write.error as Error).message).toMatch(/open cursors/u);
        expect(classifyError(write.error)).toMatchObject({ kind: "transient", retryable: true });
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
  // KnownReadBytes.total must stay a strict lower bound across all segment counts and row widths:
  // every statement that succeeds once contention closes must report overCap: false (retryable)
  // beside live queries or parked cursors, while statements whose known working set exceeds the
  // usable cap report overCap: true both beside contention and idle.
  it.each([
    {
      label: "10 x 21 MiB @ 256 MiB UPDATE SET body = NULL",
      cap: undefined,
      rowSizes: Array<number>(10).fill(21 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      label: "10 x 21 MiB @ 256 MiB DELETE",
      cap: undefined,
      rowSizes: Array<number>(10).fill(21 * MiB),
      sql: "DELETE FROM t",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      label: "4 x 50 MiB @ 256 MiB UPDATE SET body = NULL beside 3 live queries",
      cap: undefined,
      rowSizes: Array<number>(4).fill(50 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 3,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      // With readRows() pre-charging its output FlatVector plus <= 1 MiB streaming part (beside
      // the trailing unflushed memtable chunk), 41 x 5 + 1 x 3 MiB (208 MiB) fits idle while
      // 43 x 5 + 1 x 3 MiB (218 MiB) exceeds admits.
      label: "41 x 5 MiB + 1 x 3 MiB @ 256 MiB UPDATE SET body = NULL",
      cap: undefined,
      rowSizes: [...Array<number>(41).fill(5 * MiB), 3 * MiB],
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: true,
    },
    {
      label: "43 x 5 MiB + 1 x 3 MiB @ 256 MiB UPDATE SET body = NULL",
      cap: undefined,
      rowSizes: [...Array<number>(43).fill(5 * MiB), 3 * MiB],
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "44 x 5 MiB @ 256 MiB UPDATE SET body = NULL (1 MiB live)",
      cap: undefined,
      rowSizes: Array<number>(44).fill(5 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 1 * MiB,
      fits: false,
    },
    {
      label: "44 x 5 MiB @ 256 MiB UPDATE SET body = NULL (5 MiB live)",
      cap: undefined,
      rowSizes: Array<number>(44).fill(5 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "44 x 5 MiB @ 256 MiB DELETE",
      cap: undefined,
      rowSizes: Array<number>(44).fill(5 * MiB),
      sql: "DELETE FROM t",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "5 x 44 MiB @ 256 MiB UPDATE SET body = NULL",
      cap: undefined,
      rowSizes: Array<number>(5).fill(44 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "45 x 5 MiB @ 256 MiB UPDATE SET body = NULL",
      cap: undefined,
      rowSizes: Array<number>(45).fill(5 * MiB),
      sql: "UPDATE t SET body = NULL",
      liveCount: 1,
      liveBytes: 5 * MiB,
      fits: false,
    },
    {
      label: "45 x 5 MiB @ 256 MiB DELETE",
      cap: undefined,
      rowSizes: Array<number>(45).fill(5 * MiB),
      sql: "DELETE FROM t",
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

  it("1 x 45..54 MiB reopened at 64 MiB matches idle feasibility beside a 5 MiB live query", async () => {
    // Astra P2 #2 @ 9e2825fff + Round 10 pre-charged single-copy readRows(): charging both the
    // exact output FlatVector and <= 1 MiB streaming part places the idle boundary at 49 MiB
    // (49 + 1 = 50 MiB <= ~50.8 MiB admits), so 45/49 MiB stay transient and succeed after close
    // while 50..54 MiB report overCap: true both beside the live query and idle.
    Governor.stallAfterMs = null;
    for (const { mib, fits } of [
      { mib: 45, fits: true },
      { mib: 49, fits: true },
      { mib: 50, fits: false },
      { mib: 51, fits: false },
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
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(mib * MiB) }]);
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
            db.execute("UPDATE t SET body = NULL"),
          );
          expect(beside.error, `${String(mib)} MiB beside`).toMatchObject(
            fits ? TRANSIENT : DETERMINISTIC,
          );
          expect(classifyError(beside.error), `${String(mib)} MiB beside`).toMatchObject({
            retryable: fits,
          });
          await store.close();
          closed = true;
          const after = await timed(
            `1x${String(mib)} after`,
            db.execute("UPDATE t SET body = NULL"),
          );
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

  it("45 x 5 MiB UPDATE SET body = NULL stays overCap: true before and after an unrelated SELECT", async () => {
    // Fable P2-2 @ 9e2825fff: warming PageCache with a SELECT must not let a 225 MiB row read
    // bypass the 256 MiB cap or turn a deterministic overCap: true refusal into a success.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 45);
      const before = await timed("before SELECT", opened.db.execute("UPDATE t SET body = NULL"));
      expect(before.error).toMatchObject(DETERMINISTIC);
      const sel = await timed(
        "SELECT warm",
        opened.db.query("SELECT count(*) AS c, max(length(body)) AS m FROM t"),
      );
      expect(sel.error).toBeNull();
      const after = await timed("after SELECT", opened.db.execute("UPDATE t SET body = NULL"));
      expect(after.error).toMatchObject(DETERMINISTIC);
    } finally {
      await opened.close();
    }
  });

  it("10 x 21 MiB UPDATE SET body = NULL inside a same-client cursor loop is transient and succeeds after the loop", async () => {
    // Fable T5: #admitBeside must classify no-progress refusals beside parked cursors as transient
    // (overCap: false) when closing the cursor can free enough memory, matching agents.mdx.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= 10; id++)
        await opened.db.insert("t", [{ id, n: 0, body: String(id % 10).repeat(21 * MiB) }]);
      let inside: { readonly error: unknown; readonly ms: number } | null = null;
      let frames = 0;
      for await (const frame of opened.db.cursor("SELECT id, body FROM t", [], { frameRows: 1 })) {
        void frame;
        if (++frames === 1) {
          inside = await timed("inside cursor", opened.db.execute("UPDATE t SET body = NULL"));
        }
      }
      expect(frames).toBe(10);
      expect(inside?.error).toMatchObject(TRANSIENT);
      expect(classifyError(inside?.error)).toMatchObject({ retryable: true });
      expect(
        (await timed("after cursor", opened.db.execute("UPDATE t SET body = NULL"))).error,
      ).toBeNull();
    } finally {
      await opened.close();
    }
  });
});

describe("projection expression memory classification and warm-cache eviction", () => {
  it("reports zero idle otherWork and classifies the 52..62 MiB band cleanly on an idle 64 MiB owner", async () => {
    // Astra P2 #1 / Neon P2 #1 / Fable P3-B: PreparationGovernor forwards permanentBytes,
    // loanedBytes, evictableCacheBytes, and otherWorkHeldBytes, and Governor.otherWorkHeldBytes
    // excludes shared-grant lifetime bytes so idle refusals across 52.5..62 MiB are overCap: true.
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      const ok = await timed(
        "52 MiB repeat",
        opened.db.query(
          `SELECT length(repeat('x', g * ${String(52 * MiB)})) FROM generate_series(1,1) AS g`,
        ),
      );
      expect(ok.error).toBeNull();

      for (const mib of [52.5, 53, 54, 55, 62]) {
        const res = await timed(
          `${String(mib)} MiB repeat`,
          opened.db.query(
            `SELECT length(repeat('x', g * ${String(Math.round(mib * MiB))})) FROM generate_series(1,1) AS g`,
          ),
        );
        expect(res.error, `${String(mib)} MiB`).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error), `${String(mib)} MiB`).toMatchObject({ retryable: false });
      }
      // After over-cap projections have reclaimed all idle write-path forecasts, an idle owner
      // holds zero bytes of "other work" (only registered lifetime holdings remain).
      expect(opened.governor.otherWorkHeldBytes({ grants: [] })).toBe(0);
    } finally {
      await opened.close();
    }
  });

  it("keeps unflushed-memtable 1 x 1 MiB repeat(body, 30) retryable and lets required 128 KiB upper(body) succeed at 64 MiB", async () => {
    // Astra P2 #1 @ 9e2825fff: right after inserting 1 x 1 MiB at 64 MiB, the unpublished memtable
    // takes a large fallback scan minimum that shrinks once idle flush runs; Attempt 1 must not be
    // labelled overCap: true, and retrying after flush succeeds.
    Governor.stallAfterMs = null;
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
        const first = await timed(
          "first repeat 30",
          opened.db.query("SELECT length(repeat(body, 30)) AS len FROM t"),
        );
        if (first.error !== null) {
          expect(first.error).toMatchObject(TRANSIENT);
          expect(classifyError(first.error)).toMatchObject({ retryable: true });
        }
        const flushDeadline = performance.now() + 2_000;
        while (
          opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 &&
          performance.now() < flushDeadline
        )
          await new Promise((resolve) => setTimeout(resolve, 25));
        const second = await timed(
          "second repeat 30",
          opened.db.query("SELECT length(repeat(body, 30)) AS len FROM t"),
        );
        expect(second.error).toBeNull();
      } finally {
        await opened.close();
      }
    }
    // Fable P2-3 @ 9e2825fff: speculative #growthSlack must not block a required 128 KiB single-row
    // projection growth on 160 x 128 KiB at 64 MiB.
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.insert(
          "t",
          Array.from({ length: 160 }, (_, i) => ({
            id: i + 1,
            n: 0,
            body: "a".repeat(128 * 1024),
          })),
        );
        const res = await timed(
          "160x128KiB upper",
          opened.db.query("SELECT max(length(upper(body))) AS m FROM t"),
        );
        expect(res.error).toBeNull();
      } finally {
        await opened.close();
      }
    }
  });

  it("serves feasible repeat(body, 25/30) and reports overCap: true on an idle 64 MiB owner with a 20 x 1 MiB table for impossible repeat(body, 50/60)", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner(64 * MiB);
    try {
      await opened.db.migrate(schema([t]));
      for (let id = 1; id <= 20; id++)
        await opened.db.insert("t", [{ id, n: 0, body: "a".repeat(1 * MiB) }]);
      // Let any post-insert memtable flush settle so the database is genuinely idle and durable.
      await timed("warm flush", opened.db.query("SELECT length(repeat(body, 60)) FROM t"));
      const deadline = performance.now() + 2_000;
      while (opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 && performance.now() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 25));
      // With servable-aware single-row sizing, 25/30 MiB fit inside a 64 MiB cap and must succeed,
      // while 50/60 MiB cannot fit and must refuse deterministically (`overCap: true`).
      for (const k of [25, 30]) {
        const res = await opened.db.query(
          `SELECT length(repeat(body, ${String(k)})) AS len FROM t`,
        );
        expect(res.rows().length, `k=${String(k)}`).toBe(20);
      }
      for (const k of [50, 60]) {
        const res = await timed(
          `repeat(body, ${String(k)})`,
          opened.db.query(`SELECT length(repeat(body, ${String(k)})) FROM t`),
        );
        expect(res.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error), `k=${String(k)}`).toMatchObject({ retryable: false });
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: false under real parked-cursor contention and evicts warm block cache on repeat scans", async () => {
    // Fable P2-A & warm-cache #growthRoom fix: real cursor contention over 24 x 5 MiB must report
    // overCap: false (retryable) and succeed once the cursors close; warm block cache must be
    // evicted on repeat(body, 4) and repeat(body, 12) instead of blocking optional growth.
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      await fillWide(opened.db, 24);
      // Warm-cache eviction across repeat runs (k = 4 and k = 12 both fit on an idle 256 MiB owner).
      for (const k of [4, 12]) {
        for (let round = 0; round < 2; round++) {
          const res = await timed(
            `repeat(body, ${String(k)}) round ${String(round)}`,
            opened.db.query(`SELECT max(length(repeat(body, ${String(k)}))) FROM t`),
          );
          expect(res.error, `k=${String(k)} r=${String(round)}`).toBeNull();
        }
      }
      // Park four cursors (~180 MiB held) so a 60 MiB projection (repeat(body, 12)) cannot fit
      // beside them (fixed-width scalar max() no longer wastes a phantom progress reservation),
      // yet fits once they close: must be refused transient (overCap: false).
      const sql = "SELECT max(length(repeat(body, 12))) FROM t";
      const cursors: Array<ReturnType<Db["cursor"]>> = [];
      for (let i = 0; i < 4; i++) {
        const client = (await opened.connect()).db;
        const cur = client.cursor("SELECT id, body FROM t", [], { frameRows: 1 });
        await cur[Symbol.asyncIterator]().next();
        cursors.push(cur);
      }
      await new Promise((resolve) => setTimeout(resolve, 400));
      let closed = false;
      try {
        const beside = await timed("beside 3 cursors", opened.db.query(sql));
        expect(beside.error).toMatchObject(TRANSIENT);
        expect(classifyError(beside.error)).toMatchObject({ retryable: true });
        for (const cur of cursors) await cur.close();
        closed = true;
        expect((await timed("idle after", opened.db.query(sql))).error).toBeNull();
      } finally {
        if (!closed) for (const cur of cursors) await cur.close();
      }
    } finally {
      await opened.close();
    }
  });

  it("reports overCap: true on an idle 256 MiB owner for multi-column 4 x 55 MiB and JOIN + repeat", async () => {
    Governor.stallAfterMs = null;
    const opened = await productionOwner();
    try {
      const n = String(55 * MiB);
      const multi = await timed(
        "4 x 55 MiB",
        opened.db.query(
          `SELECT length(repeat('x', g * ${n})) AS a, length(repeat('y', g * ${n})) AS b, length(repeat('z', g * ${n})) AS c, length(repeat('w', g * ${n})) AS d FROM generate_series(1,1) AS g`,
        ),
      );
      expect(multi.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(multi.error)).toMatchObject({ retryable: false });

      await fillWide(opened.db, 20);
      const joinSql =
        "SELECT max(length(repeat(a.body, 11)) + length(repeat(b.body, 11)) + length(repeat(a.body, 11)) + length(repeat(b.body, 11))) FROM t a JOIN t b ON a.id = b.id";
      // Trigger idle memtable flush quickly without running the expensive JOIN twice.
      await timed(
        "warm join flush",
        opened.db.query(
          `SELECT length(repeat('x', g * ${n})) AS a, length(repeat('y', g * ${n})) AS b, length(repeat('z', g * ${n})) AS c, length(repeat('w', g * ${n})) AS d FROM generate_series(1,1) AS g`,
        ),
      );
      const deadline = performance.now() + 2_000;
      while (opened.governor.otherWorkHeldBytes({ grants: [] }) > 0 && performance.now() < deadline)
        await new Promise((resolve) => setTimeout(resolve, 25));
      const join = await timed("JOIN + repeat", opened.db.query(joinSql));
      expect(join.error).toMatchObject(DETERMINISTIC);
      expect(classifyError(join.error)).toMatchObject({ retryable: false });
    } finally {
      await opened.close();
    }
  });

  it("Round 10: pre-charged single-copy readRows allocates 0 B on over-cap refusal, bounds 1x2x24 MiB to 48 MiB, is column-order independent, and matches cold/warm at 128 MiB", async () => {
    Governor.stallAfterMs = null;
    const OrigU8 = globalThis.Uint8Array;
    const trackLargeAllocs = async (fn: () => Promise<void>): Promise<number> => {
      let bytes = 0;
      globalThis.Uint8Array = new Proxy(OrigU8, {
        construct(target, args, newTarget) {
          const inst = Reflect.construct(target, args, newTarget) as Uint8Array;
          if (typeof args[0] === "number" && args[0] >= 4 * MiB) bytes += args[0];
          return inst;
        },
      });
      try {
        await fn();
      } finally {
        globalThis.Uint8Array = OrigU8;
      }
      return bytes;
    };

    const multi4 = table(
      "u4",
      {
        id: column.integer(),
        a: column.text().nullable(),
        b: column.text().nullable(),
        c: column.text().nullable(),
        d: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );
    const multi2 = table(
      "u2",
      {
        id: column.integer(),
        body: column.text().nullable(),
        extra: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );

    // Astra P1 Repro B: 1 row x four 24 MiB @ 64 MiB -> overCap: true with 0 B large alloc.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi4]));
        await db.insert("u4", [
          {
            id: 1,
            a: "a".repeat(24 * MiB),
            b: "b".repeat(24 * MiB),
            c: "c".repeat(24 * MiB),
            d: "d".repeat(24 * MiB),
          },
        ]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        let error: unknown = null;
        const allocBytes = await trackLargeAllocs(async () => {
          try {
            await db.execute("UPDATE u4 SET a = NULL, b = NULL, c = NULL, d = NULL");
          } catch (e) {
            error = e;
          }
        });
        expect(error).toMatchObject(DETERMINISTIC);
        expect(allocBytes, "over-cap refusal must allocate 0 B of large value buffers").toBe(0);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // Astra P1 Repro C: 1 row x two 24 MiB @ 64 MiB -> succeeds with exactly 48 MiB (never 112 MiB).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi2]));
        await db.insert("u2", [{ id: 1, body: "a".repeat(24 * MiB), extra: "b".repeat(24 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const allocBytes = await trackLargeAllocs(async () => {
          await db.execute("UPDATE u2 SET body = NULL, extra = NULL");
        });
        expect(allocBytes, "single-copy pre-charged readRows allocates exactly 48 MiB").toBe(
          48 * MiB,
        );
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // Astra P2 #2: multi-column order independence (44, 12) vs (12, 44) @ 64 MiB beside 5 MiB live.
    for (const [s1, s2] of [
      [44 * MiB, 12 * MiB],
      [12 * MiB, 44 * MiB],
    ] as const) {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([multi2]));
        await db.insert("u2", [{ id: 1, body: "a".repeat(s1), extra: "b".repeat(s2) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch1 = new MessageChannel();
      const ch2 = new MessageChannel();
      owner.accept(ch1.port2);
      owner.accept(ch2.port2);
      const p1 = new ProtocolClient();
      const p2 = new ProtocolClient();
      await p1.connect(ch1.port1);
      await p2.connect(ch2.port1);
      const db = new MinnowDatabaseClient(p1, { ready: Promise.resolve() });
      const liveDb = new MinnowDatabaseClient(p2, { ready: Promise.resolve() });
      const store = liveDb.liveQuery("SELECT length($1) AS l", ["x".repeat(5 * MiB)] as never);
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      try {
        let error: unknown = null;
        const allocBytes = await trackLargeAllocs(async () => {
          try {
            await db.execute("UPDATE u2 SET body = NULL, extra = NULL");
          } catch (e) {
            error = e;
          }
        });
        expect(error).toMatchObject(DETERMINISTIC);
        expect(allocBytes).toBe(0);
      } finally {
        await store.close();
        p1.close();
        p2.close();
        ch1.port1.close();
        ch1.port2.close();
        ch2.port1.close();
        ch2.port2.close();
        await owner.close();
      }
    }

    // Fable P2-A: cold and warm cache match at 128 MiB — feasible 21 x 5 MiB (105 MiB) succeeds
    // both ways after idle writer forecast reclaim, and over-cap 22 x 5 MiB (110 MiB) refuses
    // overCap: true both ways.
    const run128 = async (rows: number, warm: boolean): Promise<unknown> => {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 512 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= rows; id++)
          await db.insert("t", [{ id, n: 0, body: "x".repeat(5 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 128 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        if (warm) await db.query("SELECT count(length(body)) FROM t");
        try {
          await db.execute("UPDATE t SET body = NULL");
          return null;
        } catch (e) {
          return e;
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    };
    expect(await run128(21, false)).toBeNull();
    expect(await run128(21, true)).toBeNull();
    expect(await run128(22, false)).toMatchObject(DETERMINISTIC);
    expect(await run128(22, true)).toMatchObject(DETERMINISTIC);
  });

  it("Round 10: handles varlen filter ExpressionMemoryError cleanly, classifies impossible projections beside tiny live queries as overCap: true, and serves fixed scalar max(length(upper(body))) after unrelated SELECT", async () => {
    Governor.stallAfterMs = null;

    // Fable P1: 2048 x 1 KiB memtable + 300 x 4 KiB durable WHERE lower/upper/trim/replace(body) = 'x'
    {
      const opened = await productionOwner();
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.execute(
          "INSERT INTO t SELECT g, 0, repeat('a', 1024) FROM generate_series(1, 2048) g",
        );
        for (const fn of [
          "lower(body) = 'x'",
          "upper(body) = 'X'",
          "trim(body) = 'x'",
          "replace(body, 'a', 'b') = 'x'",
        ]) {
          const res = await timed(fn, opened.db.query(`SELECT count(*) AS c FROM t WHERE ${fn}`));
          expect(res.error, fn).toBeNull();
        }
        await opened.db.execute(
          "INSERT INTO t SELECT g, 0, repeat('b', 4096) FROM generate_series(3001, 3300) g",
        );
        const mixed = await timed(
          "300x4KiB lower",
          opened.db.query("SELECT count(*) AS c FROM t WHERE lower(body) = 'x'"),
        );
        expect(mixed.error).toBeNull();
      } finally {
        await opened.close();
      }
    }

    // Fable P1 + Astra/Fable/Neon Round 10 P2: durable TableScan filter expressions grow via
    // ReservedGrant.growRequiredExtra when they fit, classify impossible idle filters as
    // deterministic (`overCap: true`), and classify contended filters as transient (`overCap: false`).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t, u]));
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const fit = await db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0");
        expect(fit.rows()).toEqual([{ id: 1 }]);

        const impossible = await timed(
          "1 MiB repeat(60) durable filter",
          db.query("SELECT id FROM t WHERE length(repeat(body, 60)) > 0"),
        );
        expect(impossible.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(impossible.error).retryable).toBe(false);

        // Hold ~40 MiB in a parked cursor so repeat(30) is contended (transient, retryable: true),
        // then succeeds once the cursor closes.
        const bigRows = Array.from({ length: 40 }, (_, i) => ({
          id: i + 1,
          v: i,
          note: "x".repeat(1 * MiB),
        }));
        for (let i = 0; i < 40; i += 4) await db.insert("u", bigRows.slice(i, i + 4));
        const cur = db.cursor("SELECT id, note FROM u", [], { frameRows: 10 });
        const it = cur[Symbol.asyncIterator]();
        try {
          await it.next();
          await new Promise((r) => setTimeout(r, 100));
          const contended = await timed(
            "contended 1 MiB repeat(30) filter",
            db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0"),
          );
          expect(contended.error).toMatchObject(TRANSIENT);
          expect(classifyError(contended.error).retryable).toBe(true);
        } finally {
          await it.return?.();
        }
        const afterClose = await db.query("SELECT id FROM t WHERE length(repeat(body, 30)) > 0");
        expect(afterClose.rows()).toEqual([{ id: 1 }]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Durable 8 MiB filter: repeat(3) fits (24 MiB @ 64 MiB), repeat(5) & repeat(8) are deterministic overCap: true.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(8 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        expect(
          (await db.query("SELECT count(*) AS c FROM t WHERE repeat(body, 3) = 'x'")).rows(),
        ).toEqual([{ c: 0 }]);
        for (const k of [5, 8]) {
          const huge = await timed(
            `8 MiB repeat(${String(k)}) durable filter`,
            db.query(`SELECT count(*) FROM t WHERE repeat(body, ${String(k)}) = 'x'`),
          );
          expect(huge.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
          expect(classifyError(huge.error).retryable).toBe(false);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Durable 24 MiB filter: lower(body) is deterministic overCap: true at 64 MiB (never retryable).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 256 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 0, body: "A".repeat(24 * MiB) }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const res = await timed(
          "24 MiB lower(body) durable filter",
          db.query("SELECT id FROM t WHERE lower(body) = 'x'"),
        );
        expect(res.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(res.error).retryable).toBe(false);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Astra P2 #2 + Fable P3: reopened durable 99 x 512 KiB @ 64 MiB UPDATE SET body = NULL
    // succeeds (multi-row durable pages do not over-report 1 MiB streamingPart in Pass 1).
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        const half = "a".repeat(512 * 1024);
        for (let i = 0; i < 99; i += 10) {
          const batchRows = [];
          for (let j = i; j < Math.min(99, i + 10); j++)
            batchRows.push({ id: j + 1, n: 1, body: half });
          await db.insert("t", batchRows);
        }
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const upd = await db.execute("UPDATE t SET body = NULL");
        expect(upd.affectedRows).toBe(99);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Fable P2-2: 16 x 1 MiB reopened @ 64 MiB UPDATE succeeds on the very first attempt without
    // requiring a prior unrelated SELECT to flush the WAL-replayed memtable.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let b = 0; b < 4; b++) {
          const batchRows = [];
          for (let j = 0; j < 4; j++) {
            const id = b * 4 + j + 1;
            batchRows.push({
              id,
              n: 1,
              body: (id % 2 === 0 ? "b" : "a").repeat(1 * MiB),
            });
          }
          await db.insert("t", batchRows);
        }
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const upd = await db.execute("UPDATE t SET n = 3 WHERE upper(body) LIKE 'B%'");
        expect(upd.affectedRows).toBe(8);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // Fable P3: 20 x 2 MiB inserted via two db.insert batches of 10 @ 64 MiB -> 5/5 SELECTs
    // succeed immediately without a transient first-query refusal; and 40 MiB single-row db.insert
    // @ 64 MiB idle refuses deterministically (`overCap: true`, `retryable: false`).
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        const two = "a".repeat(2 * MiB);
        await opened.db.insert(
          "t",
          Array.from({ length: 10 }, (_, i) => ({ id: i + 1, n: 1, body: two })),
        );
        await opened.db.insert(
          "t",
          Array.from({ length: 10 }, (_, i) => ({ id: i + 11, n: 1, body: two })),
        );
        for (let k = 0; k < 5; k++) {
          const r = await opened.db.query("SELECT max(length(upper(body))) AS m FROM t");
          expect(r.rows()).toEqual([{ m: 2 * MiB }]);
        }
      } finally {
        await opened.close();
      }
    }
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        const tooBig = await timed(
          "40 MiB single-row db.insert @ 64 MiB",
          opened.db.insert("t", [{ id: 1, n: 1, body: "a".repeat(40 * MiB) }]),
        );
        expect(tooBig.error).toMatchObject(DETERMINISTIC);
        expect(classifyError(tooBig.error).retryable).toBe(false);
      } finally {
        await opened.close();
      }
    }

    // Astra P2 #1: 52.5 MiB generate_series & durable 20 x 1 MiB repeat(25..40) beside tiny 19 KiB live query -> overCap: true
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= 20; id++)
          await db.insert("t", [{ id, n: 0, body: "a".repeat(1 * MiB) }]);
        await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
        for (let id = 1; id <= 4; id++)
          await db.execute(
            `INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`,
          );
        await db.execute("DROP TABLE pad");
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch1 = new MessageChannel();
      const ch2 = new MessageChannel();
      owner.accept(ch1.port2);
      owner.accept(ch2.port2);
      const p1 = new ProtocolClient();
      const p2 = new ProtocolClient();
      await p1.connect(ch1.port1);
      await p2.connect(ch2.port1);
      const db = new MinnowDatabaseClient(p1, { ready: Promise.resolve() });
      const liveDb = new MinnowDatabaseClient(p2, { ready: Promise.resolve() });
      const store = liveDb.liveQuery("SELECT 1 AS l");
      await new Promise<void>((resolve) => {
        store.subscribe(() => {
          if (store.getSnapshot().status === "ready") resolve();
        });
        if (store.getSnapshot().status === "ready") resolve();
      });
      try {
        const gs = await timed(
          "52.5 MiB generate_series beside 19 KiB live",
          db.query("SELECT length(repeat('x', g * 55050240)) FROM generate_series(1, 1) AS g"),
        );
        expect(gs.error).toMatchObject(DETERMINISTIC);
        for (const k of [25, 30, 40]) {
          const feasible = await db.query(
            `SELECT length(repeat(body, ${String(k)})) AS len FROM t`,
          );
          expect(feasible.rows().length, `k=${String(k)}`).toBe(20);
        }
        for (const k of [50, 60]) {
          const durable = await timed(
            `durable 20x1 repeat(${String(k)}) beside 19 KiB live`,
            db.query(`SELECT length(repeat(body, ${String(k)})) FROM t`),
          );
          expect(durable.error, `k=${String(k)}`).toMatchObject(DETERMINISTIC);
          expect(classifyError(durable.error).retryable, `k=${String(k)}`).toBe(false);
        }
      } finally {
        await store.close();
        p1.close();
        p2.close();
        ch1.port1.close();
        ch1.port2.close();
        ch2.port1.close();
        ch2.port2.close();
        await owner.close();
      }
    }

    // Fable P2-B: 20 x 2 MiB @ 64 MiB Q1/Q2/Q3 max(length(upper(body))) succeeds before & after unrelated SELECT
    {
      const opened = await productionOwner(64 * MiB);
      try {
        await opened.db.migrate(schema([t]));
        await opened.db.execute(
          `INSERT INTO t SELECT g, 0, repeat('a', ${String(2 * MiB)}) FROM generate_series(1, 20) g`,
        );
        expect(
          (await timed("Q1", opened.db.query("SELECT max(length(upper(body))) AS m FROM t"))).error,
        ).toBeNull();
        expect(
          (
            await timed(
              "Q2",
              opened.db.query("SELECT count(*) AS c FROM t WHERE length(upper(body)) > 5"),
            )
          ).error,
        ).toBeNull();
        expect(
          (await timed("Q3", opened.db.query("SELECT max(length(upper(body))) AS m FROM t"))).error,
        ).toBeNull();
      } finally {
        await opened.close();
      }
    }
  });

  it("Round 12: handles multi-term/nested pushed filters, FilterOperator HAVING/subquery filters, DML owned delivery with ModifySpool, and parked-cursor single-row insert classification", async () => {
    Governor.stallAfterMs = null;

    // 1. Astra P2 #1 + Fable P2-1 Repro A/B: memtable & durable 1 MiB nested/multi-term filters @ 64 MiB
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        await db.insert("t", [{ id: 1, n: 1, body: "a".repeat(1 * MiB) }]);
        expect(
          (
            await db.query(
              "SELECT id FROM t WHERE length(repeat(body, 15)) + length(repeat(body, 16)) > 0",
            )
          ).rows(),
        ).toEqual([{ id: 1 }]);
        expect(
          (
            await db.query(
              "SELECT id FROM t WHERE length(repeat(body, 15)) > 0 AND length(repeat(body, 16)) > 0",
            )
          ).rows(),
        ).toEqual([{ id: 1 }]);
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        await timed("flush", db.query("SELECT length(repeat(body, 60)) FROM t"));
        expect(
          (await db.query("SELECT id FROM t WHERE length(lower(repeat(body, 3))) > 0")).rows(),
        ).toEqual([{ id: 1 }]);
        expect(
          (
            await db.query(
              "SELECT id FROM t WHERE length(repeat(body, 2)) + length(repeat(body, 3)) > 0",
            )
          ).rows(),
        ).toEqual([{ id: 1 }]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // 2. Neon P1 + Fable P3 doubling: durable 20 x 1 MiB multi-term & additive filters @ 64 MiB
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= 20; id++)
          await db.insert("t", [{ id, n: 1, body: "a".repeat(1 * MiB) }]);
        await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
        for (let id = 1; id <= 4; id++)
          await db.execute(
            `INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`,
          );
        await db.execute("DROP TABLE pad");
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        for (const where of [
          "length(repeat(body, 11)) + length(repeat(body, 12)) > 0",
          "length(repeat(body, 20)) + length(repeat(body, 5)) > 0",
          "length(repeat(body, 15)) + length(repeat(body, 16)) + length(repeat(body, 4)) > 0",
          "length(repeat(body, 16)) + length(repeat(body, 16)) + length(repeat(body, 4)) > 0",
          "length(repeat(body, 20)) > 0 AND length(repeat(body, 25)) > 0",
        ]) {
          expect(
            (await db.query(`SELECT count(*) AS c FROM t WHERE ${where}`)).rows(),
            where,
          ).toEqual([{ c: 20 }]);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // 3. Neon P2: non-pushed FilterOperator (LIMIT subquery WHERE & HAVING) reclaims and classifies
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t]));
        for (let id = 1; id <= 4; id++)
          await db.insert("t", [{ id, n: 1, body: "a".repeat(1 * MiB) }]);
        await db.execute("CREATE TABLE pad (id INTEGER PRIMARY KEY, body TEXT)");
        for (let id = 1; id <= 4; id++)
          await db.execute(
            `INSERT INTO pad VALUES (${String(id)}, repeat('z', ${String(4 * MiB)}))`,
          );
        await db.execute("DROP TABLE pad");
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        expect(
          (
            await db.query(
              "SELECT count(*) AS c FROM (SELECT id, body FROM t LIMIT 4) s WHERE length(repeat(body, 25)) > 0",
            )
          ).rows(),
        ).toEqual([{ c: 4 }]);
        expect(
          (
            await db.query("SELECT id FROM t GROUP BY id HAVING length(repeat(max(body), 25)) > 0")
          ).rows().length,
        ).toBe(4);
        for (const [label, sql] of [
          [
            "LIMIT sub 60",
            "SELECT count(*) AS c FROM (SELECT id, body FROM t LIMIT 4) s WHERE length(repeat(body, 60)) > 0",
          ],
          ["HAVING 60", "SELECT id FROM t GROUP BY id HAVING length(repeat(max(body), 60)) > 0"],
        ] as const) {
          const res = await timed(label, db.query(sql));
          expect(res.error, label).toMatchObject(DETERMINISTIC);
          expect(classifyError(res.error).retryable, label).toBe(false);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }

    // 4. Fable P2-2: DML with ModifySpool + owned JsonPhaseOperator delivery succeeds at default cap
    {
      const opened = await productionOwner();
      try {
        await opened.db.migrate(schema([t, u]));
        const body = "a".repeat(400 * 1024);
        await opened.db.insert("t", [
          { id: 1, n: 1, body },
          { id: 2, n: 2, body },
          { id: 3, n: 3, body },
        ]);
        expect(
          (
            await opened.db.execute(
              "UPDATE t SET n = 5 WHERE length(body || body) + length(body || body || body) > 0",
            )
          ).affectedRows,
        ).toBe(3);
        expect(
          (
            await opened.db.execute(
              "UPDATE t SET n = length(body || body) + length(body || body || body)",
            )
          ).affectedRows,
        ).toBe(3);
        expect(
          (
            await opened.db.execute(
              "INSERT INTO u SELECT id, length(body || body) + length(body || body || body), body FROM t",
            )
          ).affectedRows,
        ).toBe(3);
        expect(
          (
            await opened.db.execute(
              "DELETE FROM t WHERE length(body || body) + length(body || body || body) > 0",
            )
          ).affectedRows,
        ).toBe(3);
      } finally {
        await opened.close();
      }
    }

    // 5. Astra P2 #2: impossible 32 MiB single-row db.insert @ 64 MiB stays overCap: true beside a
    //    parked cursor, while feasible 16 MiB stays overCap: false and succeeds after cursor close.
    {
      const backend = new MemoryBackend();
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      {
        const ch = new MessageChannel();
        writer.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        await db.migrate(schema([t, u]));
        for (let i = 0; i < 40; i += 4) {
          await db.insert(
            "t",
            Array.from({ length: 4 }, (_, j) => ({
              id: i + j + 1,
              n: 1,
              body: "x".repeat(1 * MiB),
            })),
          );
        }
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await writer.close();
      }
      const reopened = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      reopened.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        const cur = db.cursor("SELECT id, body FROM t", [], { frameRows: 10 });
        const it = cur[Symbol.asyncIterator]();
        try {
          await it.next();
          await new Promise((r) => setTimeout(r, 100));
          const impossible = await timed(
            "32 MiB insert beside parked cursor",
            db.insert("u", [{ id: 1, v: 1, note: "a".repeat(32 * MiB) }]),
          );
          expect(impossible.error).toMatchObject(DETERMINISTIC);
          expect(classifyError(impossible.error).retryable).toBe(false);

          const feasible = await timed(
            "16 MiB insert beside parked cursor",
            db.insert("u", [{ id: 2, v: 1, note: "a".repeat(16 * MiB) }]),
          );
          expect(feasible.error).toMatchObject(TRANSIENT);
          expect(classifyError(feasible.error).retryable).toBe(true);
        } finally {
          await it.return?.();
        }
        await db.insert("u", [{ id: 2, v: 1, note: "a".repeat(16 * MiB) }]);
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await reopened.close();
      }
    }
  });

  it("Round 13 (Astra P1): FilterOperator evaluates compound nextval() predicates row-by-row so memory growth never advances a sequence twice", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([t]));
      const body = "a".repeat(64 * 1024);
      await db.insert(
        "t",
        Array.from({ length: 8 }, (_, i) => ({ id: i + 1, body })),
      );
      await db.execute("CREATE SEQUENCE s");
      const res = await db.execute(
        "SELECT id FROM (SELECT id, body FROM t LIMIT 8) q WHERE nextval('s') + length(repeat(body, 32)) <= 2097160",
      );
      const rows = [...res];
      expect(rows.map((r) => r.id)).toEqual([1, 2, 3, 4, 5, 6, 7, 8]);
      const currRes = await db.query("SELECT currval('s') AS cur");
      expect([...currRes]).toEqual([{ cur: 8n }]);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("Round 13 (Astra P2 #1 + Neon P1): fresh memtable pushed filters capture retired varlen bytes and avoid spin loops", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const backend = new MemoryBackend();
    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      await db.migrate(schema([t]));
      await db.insert("t", [{ id: 1, body: "a".repeat(1 * MiB) }]);
      const runFresh = async (sql: string) => {
        const t0 = performance.now();
        const res = await db.query(sql);
        return { rows: [...res], ms: performance.now() - t0 };
      };
      const asymmetric = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 1)) + length(repeat(body, 30)) > 0",
      );
      expect(asymmetric.rows).toEqual([{ id: 1 }]);
      expect(asymmetric.ms).toBeLessThan(QUICK_MS);

      const reverse = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 30)) + length(repeat(body, 1)) > 0",
      );
      expect(reverse.rows).toEqual([{ id: 1 }]);
      expect(reverse.ms).toBeLessThan(QUICK_MS);

      const multiTerm = await runFresh(
        "SELECT id FROM t WHERE length(repeat(body, 23)) + length(repeat('b', 675840)) + length(repeat('c', 4096)) > 0",
      );
      expect(multiTerm.rows).toEqual([{ id: 1 }]);
      expect(multiTerm.ms).toBeLessThan(QUICK_MS);
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("Round 13 (Astra P2 #2 + Neon P2): parked-cursor inserts use exact cell byte floors across UTF-8, json, jsonb, and text[]", async () => {
    const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        j: column.json().nullable(),
        jb: column.jsonb().nullable(),
        arr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    const backend = new MemoryBackend();
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([t, u]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "t",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const cases = [
      {
        name: "16 MiB multibyte UTF-8 text",
        row: { id: 1, txt: "界".repeat(Math.floor((16 * MiB) / 3)), j: null, jb: null, arr: null },
        deterministic: false,
      },
      {
        name: "4 MiB jsonb",
        row: {
          id: 2,
          txt: null,
          j: null,
          jb: JSON.stringify({ p: "a".repeat(4 * MiB) }),
          arr: null,
        },
        deterministic: false,
      },
      {
        name: "5 MiB json",
        row: {
          id: 3,
          txt: null,
          j: JSON.stringify({ p: "a".repeat(5 * MiB) }),
          jb: null,
          arr: null,
        },
        deterministic: false,
      },
      {
        name: "12 MiB text[]",
        row: {
          id: 4,
          txt: null,
          j: null,
          jb: null,
          arr: Array.from({ length: 12 }, () => "a".repeat(1 * MiB)),
        },
        deterministic: false,
      },
      {
        // 20 MiB × 3 = 60 MiB > 55.6 MiB usable cap (pins the 3× write floor: a 2× floor would be 40 MiB).
        name: "20 MiB text exceeds 3x floor",
        row: { id: 5, txt: "a".repeat(20 * MiB), j: null, jb: null, arr: null },
        deterministic: true,
      },
    ];

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      // 1 parked cursor leaves room for metadata admission so every case reaches BatchInputSource
      // and tests exactCellPayloadBytes + the 3x single-row floor directly.
      const it = db.cursor("SELECT id, body FROM t", [], { frameRows: 10 })[Symbol.asyncIterator]();
      const refusedFeasible: typeof cases = [];
      try {
        await it.next();
        await new Promise((r) => setTimeout(r, 100));
        for (const c of cases) {
          const res = await timed(c.name, db.insert("u", [c.row]));
          if (c.deterministic) {
            expect(res.error, c.name).toMatchObject(DETERMINISTIC);
            expect(classifyError(res.error).retryable, c.name).toBe(false);
          } else if (res.error !== null) {
            expect(res.error, c.name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, c.name).toBe(true);
            refusedFeasible.push(c);
          }
        }
        // At least the 16 MiB UTF-8 case must have hit parked-cursor contention directly.
        expect(refusedFeasible.length).toBeGreaterThan(0);
      } finally {
        await it.return?.();
      }
      for (const c of refusedFeasible) {
        await db.insert("u", [c.row]);
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("Round 13/14 (Fable P1 + P2): UPDATE ... RETURNING under tight cap never hangs, succeeds cleanly when feasible after idle flush, and never flips after overCap:true", async () => {
    const previousStall = Governor.stallAfterMs;
    Governor.stallAfterMs = null;
    try {
      const t = table(
        "t",
        { id: column.integer(), n: column.integer(), body: column.text() },
        { primaryKey: ["id"] },
      );
      const u = table(
        "u",
        { id: column.integer(), v: column.integer(), body: column.text() },
        { primaryKey: ["id"] },
      );
      const s = schema([t, u]);
      const sql =
        "UPDATE t SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)";

      // 1536 KiB fits cleanly once idle writer forecasts/memtables are reclaimed.
      {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          const pad = "x".repeat(1536 * 1024);
          await db.migrate(s);
          await db.insert("t", [
            { id: 1, n: 0, body: pad },
            { id: 2, n: 0, body: pad },
            { id: 3, n: 0, body: pad },
          ]);
          await db.execute("INSERT INTO u SELECT id, 1, body FROM t");
          await db.execute(
            "INSERT INTO u SELECT id, 1, body FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
          );
          for (let attempt = 1; attempt <= 2; attempt++) {
            const label = `64M 1536K attempt #${String(attempt)}`;
            const res = await timed(label, db.execute(sql));
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            expect(res.error, label).toBeNull();
          }
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }

      // 2048 KiB after 5-step preamble now succeeds 3/3 after fixing reclaimRoom double-subtraction,
      // and 2560 KiB genuinely exceeds the 64 MiB cap: never hangs in commit growth and every
      // subsequent retry after overCap:true fails the same way (never flips to OK).
      for (const [kb, shouldFit] of [
        [2048, true],
        [2560, false],
      ] as const) {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          const pad = "x".repeat(kb * 1024);
          await db.migrate(s);
          await db.insert("t", [
            { id: 1, n: 0, body: pad },
            { id: 2, n: 0, body: pad },
            { id: 3, n: 0, body: pad },
          ]);
          await db.execute("INSERT INTO u SELECT id, 1, body FROM t");
          await db.execute(
            "INSERT INTO u SELECT id, 1, body FROM t ON CONFLICT (id) DO UPDATE SET v = excluded.v + 1",
          );
          for (let attempt = 1; attempt <= 3; attempt++) {
            const label = `64M ${String(kb)}K attempt #${String(attempt)}`;
            const res = await timed(label, db.execute(sql));
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            if (shouldFit) {
              expect(res.error, label).toBeNull();
            } else {
              expect(res.error, label).toMatchObject(DETERMINISTIC);
              expect(classifyError(res.error).retryable, label).toBe(false);
            }
          }
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }

      // Single-table 1600K & 1856K loops: 4/4 succeed with zero DET->OK flips or commit hangs.
      const f = table(
        "f",
        {
          id: column.integer(),
          n: column.integer(),
          note: column.text(),
          body: column.text(),
        },
        { primaryKey: ["id"] },
      );
      for (const kb of [1600, 1856]) {
        const backend = new MemoryBackend();
        const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
        const ch = new MessageChannel();
        owner.accept(ch.port2);
        const proto = new ProtocolClient();
        await proto.connect(ch.port1);
        const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
        try {
          await db.migrate(schema([f]));
          const pad = "x".repeat(kb * 1024);
          for (let i = 1; i <= 3; i++) {
            await db.insert("f", [{ id: i, n: 0, note: "n", body: pad }]);
          }
          for (let attempt = 1; attempt <= 4; attempt++) {
            const label = `64M single-table ${String(kb)}K #${String(attempt)}`;
            const res = await timed(
              label,
              db.execute(
                "UPDATE f SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)",
              ),
            );
            expect(res.ms, label).toBeLessThan(QUICK_MS);
            expect(res.error, label).toBeNull();
          }
          const sumRes = await db.query("SELECT sum(n) AS total FROM f");
          expect([...sumRes]).toEqual([{ total: 12 }]);
        } finally {
          proto.close();
          ch.port1.close();
          ch.port2.close();
          const closeStart = Date.now();
          await owner.close();
          expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
        }
      }
    } finally {
      Governor.stallAfterMs = previousStall;
    }
  });

  it("Round 14 (Astra P2-1/2/3 + Neon P1): classifies VALUES overflow, RETURNING/MERGE parked-cursor pool loans, and array string literals accurately", async () => {
    // 1. Astra P2-3: SQL INSERT ... VALUES overflow throws typed deterministic MemoryAdmissionError.
    {
      const t = table("t", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
      const owner = await openOwner({ backend: new MemoryBackend(), memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      owner.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      try {
        await db.migrate(schema([t]));
        for (const sql of [
          "INSERT INTO t VALUES (1, repeat('a', 67108864)) RETURNING id",
          "INSERT INTO t VALUES (1, repeat('a', 67108864))",
        ]) {
          const res = await timed(sql, db.execute(sql));
          expect(res.error, sql).toMatchObject(DETERMINISTIC);
          const classified = classifyError(res.error);
          expect(classified.kind, sql).toBe("sql");
          expect(classified.retryable, sql).toBe(false);
        }
      } finally {
        proto.close();
        ch.port1.close();
        ch.port2.close();
        await owner.close();
      }
    }

    // 2. Astra P2-1, Astra P2-2, and Neon P1 on disk-backed tables beside parked cursors.
    const backend = new MemoryBackend();
    const pad = table("pad", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const t = table(
      "t",
      { id: column.integer(), n: column.integer(), body: column.text() },
      { primaryKey: ["id"] },
    );
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        arr: column.array("bigint").nullable(),
        tarr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([pad, t, u]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "pad",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      await db.insert("t", [{ id: 1, n: 0, body: "a".repeat(1 * MiB) }]);
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      const cur1 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur2 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c1 = cur1[Symbol.asyncIterator]();
      const c2 = cur2[Symbol.asyncIterator]();
      const bigintLit = `{${"1234567890123456789,".repeat(950_000)}0}`;
      const wsTextLit = `{${"   ".repeat(2_000_000)}a}`;
      try {
        await c1.next();
        await c2.next();
        await new Promise((r) => setTimeout(r, 100));

        const cases: Array<{ readonly name: string; readonly run: () => Promise<unknown> }> = [
          {
            name: "Astra P2-2 bigint[] literal",
            run: () => db.insert("u", [{ id: 10, txt: null, arr: bigintLit, tarr: null }]),
          },
          {
            name: "Neon P1 UPDATE..RETURNING 2+3+4",
            run: () =>
              db.execute(
                "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 2)) + length(repeat(body, 3)) + length(repeat(body, 4)) AS big",
              ),
          },
          {
            name: "Neon P1 UPDATE..RETURNING 1+18",
            run: () =>
              db.execute(
                "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 18)) AS big",
              ),
          },
          {
            name: "Neon P1 MERGE 1+18",
            run: () =>
              db.execute(
                "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = t.n + length(repeat(t.body, 1)) + length(repeat(t.body, 18))",
              ),
          },
        ];
        for (const c of cases) {
          const res = await timed(c.name, c.run());
          expect(res.error, c.name).toMatchObject(TRANSIENT);
          expect(classifyError(res.error).retryable, c.name).toBe(true);
        }

        // Astra P2-1 & P2-2 whitespace literal: either succeed under contention or refuse transient
        // (never overCap: true).
        for (const [name, run] of [
          [
            "Astra P2-1 INSERT..RETURNING 4+5",
            () =>
              db.execute(
                "INSERT INTO u(id,txt) VALUES (2,repeat('a',524288)) RETURNING id,length(repeat(txt,4)) AS a,length(repeat(txt,5)) AS b",
              ),
          ],
          [
            "Astra P2-2 text[] ws literal",
            () => db.insert("u", [{ id: 11, txt: null, arr: null, tarr: wsTextLit }]),
          ],
        ] as const) {
          const res = await timed(name, run());
          if (res.error !== null) {
            expect(res.error, name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, name).toBe(true);
          }
        }
      } finally {
        await c1.return?.();
        await c2.return?.();
      }

      // Every refused operation succeeds once cursors close.
      await db.insert("u", [{ id: 10, txt: null, arr: bigintLit, tarr: null }]);
      await db.execute(
        "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 2)) + length(repeat(body, 3)) + length(repeat(body, 4)) AS big",
      );
      await db.execute(
        "UPDATE t SET n = n + 1 WHERE id = 1 RETURNING id, length(repeat(body, 1)) + length(repeat(body, 18)) AS big",
      );
      await db.execute(
        "MERGE INTO t USING (SELECT 1 AS id) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET n = t.n + length(repeat(t.body, 1)) + length(repeat(t.body, 18))",
      );
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }
  });

  it("Round 15 (Astra P2-1/2/3, Neon P1-1/2 & P2-1, Fable P2): classifies VALUES/SpillIo/ResultSink/array literals and eliminates db.transaction() DET->OK flips", async () => {
    // 1. Astra P2-1/2/3 + Neon P1-1/2 + Neon P2-1 on a 64 MiB disk-backed DB.
    const backend = new MemoryBackend();
    const pad = table("pad", { id: column.integer(), body: column.text() }, { primaryKey: ["id"] });
    const u = table(
      "u",
      {
        id: column.integer(),
        txt: column.text().nullable(),
      },
      { primaryKey: ["id"] },
    );
    const u2 = table(
      "u2",
      {
        id: column.integer(),
        txt: column.text().nullable(),
        arr: column.array("bigint").nullable(),
        tarr: column.array("text").nullable(),
      },
      { primaryKey: ["id"] },
    );
    {
      const writer = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
      const ch = new MessageChannel();
      writer.accept(ch.port2);
      const proto = new ProtocolClient();
      await proto.connect(ch.port1);
      const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
      await db.migrate(schema([pad, u, u2]));
      for (let i = 0; i < 20; i += 4) {
        await db.insert(
          "pad",
          Array.from({ length: 4 }, (_, j) => ({ id: i + j + 1, body: "x".repeat(1 * MiB) })),
        );
      }
      await db.insert("u", [{ id: 100, txt: "w".repeat(2 * MiB) }]);
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await writer.close();
    }

    const owner = await openOwner({ backend, memoryLimitBytes: 64 * MiB });
    const ch = new MessageChannel();
    owner.accept(ch.port2);
    const proto = new ProtocolClient();
    await proto.connect(ch.port1);
    const db = new MinnowDatabaseClient(proto, { ready: Promise.resolve() });
    try {
      // Neon P2-1: Idle 64 MiB INSERT ... RETURNING with 3 x 3 MiB output columns succeeds.
      {
        const res = await db.execute(
          "INSERT INTO u2(id, txt) VALUES (18, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3",
        );
        const rows = [...res] as Array<{ id: number; b1: string; b2: string; b3: string }>;
        expect(rows).toHaveLength(1);
        expect(rows[0]?.id).toBe(18);
        expect(rows[0]?.b1.length).toBe(3 * MiB);
        expect(rows[0]?.b2.length).toBe(3 * MiB);
        expect(rows[0]?.b3.length).toBe(3 * MiB);
      }

      // Park two cursors holding ~36 MiB of the 64 MiB cap.
      const cur1 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur2 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c1 = cur1[Symbol.asyncIterator]();
      const c2 = cur2[Symbol.asyncIterator]();
      try {
        await c1.next();
        await c2.next();
        await new Promise((r) => setTimeout(r, 100));

        // Cases that MUST refuse transient (never overCap: true) while parked and succeed once idle.
        const mustBeTransient: Array<{
          readonly name: string;
          readonly run: () => Promise<unknown>;
        }> = [
          {
            name: "Astra P2-1 / Neon P1-1 VALUES 10M plain",
            run: () => db.execute("INSERT INTO u(id, txt) VALUES (1, repeat('a', 10485760))"),
          },
          {
            name: "Astra P2-1 / Neon P1-1 VALUES 10M RETURNING",
            run: () =>
              db.execute("INSERT INTO u(id, txt) VALUES (2, repeat('a', 10485760)) RETURNING id"),
          },
          {
            name: "Astra P2-2 VALUES temp 24M expression",
            run: () =>
              db.execute("INSERT INTO u(id, txt) VALUES (3, length(repeat('a', 25165824))::text)"),
          },
          {
            name: "Neon P1-2 INSERT 3M RETURNING 4 cols",
            run: () =>
              db.execute(
                "INSERT INTO u(id, txt) VALUES (5, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
              ),
          },
          {
            name: "Neon P1-2 UPDATE 2M RETURNING 4 cols",
            run: () =>
              db.execute(
                "UPDATE u SET id = id WHERE id = 100 RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
              ),
          },
        ];
        for (const c of mustBeTransient) {
          const res = await timed(c.name, c.run());
          expect(res.error, c.name).toMatchObject(TRANSIENT);
          expect(classifyError(res.error).retryable, c.name).toBe(true);
        }
      } finally {
        await c1.return?.();
        await c2.return?.();
      }

      // Every parked-refused statement succeeds once cursors close (run RETURNING checks before the
      // 10 MiB inserts grow table `u`'s merge forecast by 20 MiB).
      await db.execute(
        "INSERT INTO u(id, txt) VALUES (5, repeat('z', 3145728)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
      );
      await db.execute(
        "UPDATE u SET id = id WHERE id = 100 RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4",
      );
      await db.execute("INSERT INTO u(id, txt) VALUES (1, repeat('a', 10485760))");
      await db.execute("INSERT INTO u(id, txt) VALUES (2, repeat('a', 10485760)) RETURNING id");
      await db.execute("INSERT INTO u(id, txt) VALUES (3, length(repeat('a', 25165824))::text)");
      const row3 = [...(await db.query("SELECT txt FROM u WHERE id = 3"))] as Array<{
        txt: string;
      }>;
      expect(row3).toEqual([{ txt: "25165824" }]);

      // Astra P2-3 + Neon P1-2 (1M x 5 cols): succeed or refuse transient (NEVER overCap: true)
      // while parked.
      const cur3 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const cur4 = db.cursor("SELECT id, body FROM pad", [], { frameRows: 18 });
      const c3 = cur3[Symbol.asyncIterator]();
      const c4 = cur4[Symbol.asyncIterator]();
      const nullBigintLit = `{${"NULL,".repeat(2_400_000)}NULL}`;
      const nullTextLit = `{${"NULL,".repeat(2_400_000)}NULL}`;
      const nbspTextLit = `{${"\u00A0".repeat(2_000_000)}a}`;
      try {
        await c3.next();
        await c4.next();
        await new Promise((r) => setTimeout(r, 100));
        const okOrTransient: Array<{
          readonly name: string;
          readonly run: () => Promise<unknown>;
        }> = [
          {
            name: "Neon P1-2 INSERT 1M RETURNING 5 cols",
            run: () =>
              db.execute(
                "INSERT INTO u2(id, txt) VALUES (4, repeat('z', 1048576)) RETURNING id, txt AS b1, txt AS b2, txt AS b3, txt AS b4, txt AS b5",
              ),
          },
          {
            name: "Astra P2-3 bigint[] 2.4M NULLs",
            run: () => db.insert("u2", [{ id: 10, txt: null, arr: nullBigintLit, tarr: null }]),
          },
          {
            name: "Astra P2-3 text[] 2.4M NULLs",
            run: () => db.insert("u2", [{ id: 11, txt: null, arr: null, tarr: nullTextLit }]),
          },
          {
            name: "Astra P2-3 text[] 2M NBSP",
            run: () => db.insert("u2", [{ id: 12, txt: null, arr: null, tarr: nbspTextLit }]),
          },
        ];
        for (const c of okOrTransient) {
          const res = await timed(c.name, c.run());
          if (res.error !== null) {
            expect(res.error, c.name).toMatchObject(TRANSIENT);
            expect(classifyError(res.error).retryable, c.name).toBe(true);
          }
        }
      } finally {
        await c3.return?.();
        await c4.return?.();
      }
    } finally {
      proto.close();
      ch.port1.close();
      ch.port2.close();
      await owner.close();
    }

    // 2. Fable P2: db.transaction() 64 MiB 1728K & 2048K succeed 4/4 with zero DET->OK flips.
    const f = table(
      "f",
      {
        id: column.integer(),
        n: column.integer(),
        note: column.text(),
        body: column.text(),
      },
      { primaryKey: ["id"] },
    );
    const txUpdate =
      "UPDATE f SET n = n + 1 WHERE length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)";
    for (const kb of [1728, 2048]) {
      const txOwner = await openOwner({ backend: new MemoryBackend(), memoryLimitBytes: 64 * MiB });
      const txCh = new MessageChannel();
      txOwner.accept(txCh.port2);
      const txProto = new ProtocolClient();
      await txProto.connect(txCh.port1);
      const txDb = new MinnowDatabaseClient(txProto, { ready: Promise.resolve() });
      try {
        await txDb.migrate(schema([f]));
        const bodyPad = "x".repeat(kb * 1024);
        for (let i = 1; i <= 3; i++) {
          await txDb.insert("f", [{ id: i, n: 0, note: "n", body: bodyPad }]);
        }
        for (let attempt = 1; attempt <= 4; attempt++) {
          const label = `tx 64M ${String(kb)}K #${String(attempt)}`;
          const res = await timed(
            label,
            txDb.transaction(async (tx) => {
              await tx.execute(txUpdate);
            }),
          );
          expect(res.ms, label).toBeLessThan(QUICK_MS);
          expect(res.error, label).toBeNull();
        }
        const sumRes = await txDb.query("SELECT sum(n) AS total FROM f");
        expect([...sumRes]).toEqual([{ total: 12 }]);
      } finally {
        txProto.close();
        txCh.port1.close();
        txCh.port2.close();
        const closeStart = Date.now();
        await txOwner.close();
        expect(Date.now() - closeStart).toBeLessThan(QUICK_MS);
      }
    }

    // 3. Clean-tx retry guard: nextval() fired in WHERE before 53200 must NOT retry/double-advance.
    {
      const seqOwner = await openOwner({
        backend: new MemoryBackend(),
        memoryLimitBytes: 64 * MiB,
      });
      const seqCh = new MessageChannel();
      seqOwner.accept(seqCh.port2);
      const seqProto = new ProtocolClient();
      await seqProto.connect(seqCh.port1);
      const seqDb = new MinnowDatabaseClient(seqProto, { ready: Promise.resolve() });
      try {
        await seqDb.migrate(schema([f]));
        await seqDb.execute("CREATE SEQUENCE s");
        const bodyPad = "x".repeat(2048 * 1024);
        for (let i = 1; i <= 3; i++) {
          await seqDb.insert("f", [{ id: i, n: 0, note: "n", body: bodyPad }]);
        }
        const res = await timed(
          "tx nextval in WHERE refusal",
          seqDb.transaction(async (tx) => {
            await tx.execute(
              "UPDATE f SET n = n + 1 WHERE nextval('s') > 0 AND length(body || body) + length(body || body || body) > 0 RETURNING id, length(body || body)",
            );
          }),
        );
        expect(res.error).toMatchObject(DETERMINISTIC);
        const after = [...(await seqDb.execute("SELECT nextval('s') AS v"))] as Array<{
          v: bigint;
        }>;
        expect(after).toEqual([{ v: 2n }]);
      } finally {
        seqProto.close();
        seqCh.port1.close();
        seqCh.port2.close();
        await seqOwner.close();
      }
    }
  });
});
