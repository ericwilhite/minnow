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
 *   needs all 300 MiB at once; once the live query closed, `overCap: true`.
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
async function productionOwner() {
  const owner = await openOwner({ backend: new MemoryBackend() });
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
 * Astra P2: a bulk UPDATE beside a live query that keeps a parameter. 60 rows of 5 MiB never fit
 * at the cap (its row read needs all 300 MiB at once): deterministic, beside the live query and
 * after it closes. 21 rows fit once the live query closes: transient beside it, then applied.
 */
describe.each([
  { rows: 60, parameter: 1 * MiB, fits: false },
  { rows: 60, parameter: 5 * MiB, fits: false },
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
