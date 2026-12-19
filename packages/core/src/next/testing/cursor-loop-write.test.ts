/**
 * Writing inside a `for await (const frame of db.cursor(...))` loop on the same client.
 *
 * Law: engine/transactions.mdx and PostgreSQL. A cursor reads one snapshot, taken when it opens;
 * statements issued while it is open (on its session, as with PostgreSQL's DECLARE/FETCH, or on
 * another connection) run and commit without waiting for it, and never change what it returns. A
 * streaming cursor larger than its result window cannot finish until the caller takes its next
 * frame, so a later request on its session that waited for it would wait for the caller, who
 * waits for that request: a deadlock the abandoned-stream sweep ended 30 s later by failing the
 * cursor with SessionLostError (Fable High, P2).
 *
 * A cursor outside a transaction therefore releases its session once it has started. A cursor
 * that holds its session (inside a transaction, where statements cannot overlap, or a row-locking
 * one, which holds the writer turn) keeps strict order: a request behind it waits while the
 * cursor can still end on its own, and is refused at once, with nothing run, when the cursor waits
 * for its caller (a full window of frames not taken).
 */
import { afterEach, expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { PreparedPlan } from "../exec/executor.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 120_000 });

type Owner = Awaited<ReturnType<typeof publicOwner>>;
const owners: Owner[] = [];
afterEach(async () => {
  vi.restoreAllMocks();
  for (const owner of owners.splice(0)) await owner.close();
});

/** Rows of about 230 bytes each: 50,000 of them are about 11 MB, far over the 2 MiB window. */
const ROWS = 50_000;
const SELECT = "SELECT id, v, note FROM u ORDER BY id";
/**
 * Bounds below the 30 s abandoned-stream sweep the stall ended in (protocol.ts
 * `ABANDONED_STREAM_MS`), generous for a loaded machine: one statement, and a whole loop.
 */
const QUICK_MS = 10_000;
const LOOP_MS = 25_000;

async function setup(rows = ROWS) {
  const owner = await publicOwner({ transactionIdleTimeoutMs: 60_000 });
  owners.push(owner);
  const channel = new MessageChannel();
  const protocol = new ProtocolClient();
  owner.server.accept(channel.port2);
  await protocol.connect(channel.port1);
  const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
  await db.execute("CREATE TABLE u(id INTEGER PRIMARY KEY, v INTEGER NOT NULL, note TEXT)");
  await db.execute(
    `INSERT INTO u SELECT g, 0, repeat('n', 220) || g FROM generate_series(1, ${String(rows)}) g`,
  );
  return { owner, db, protocol };
}

/** Rejects with a timeout error if `promise` takes longer than `ms`. */
async function within<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(new Error(`${what} took longer than ${String(ms)} ms`));
        }, ms);
      }),
    ]);
  } finally {
    clearTimeout(timer);
  }
}

const REFUSED = /cursor is still open and waits for its caller/u;

const v7 = async (db: MinnowDatabaseClient) =>
  Number(((await db.query("SELECT v FROM u WHERE id = 7")).rows()[0] as { v: unknown }).v);

it("an UPDATE in every frame of a same-client cursor commits at once; the cursor keeps its snapshot", async () => {
  const { db } = await setup();
  const started = Date.now();
  let frames = 0,
    rows = 0,
    expectedId = 1;
  const errors: unknown[] = [];
  const loop = (async () => {
    for await (const frame of db.cursor<{ id: unknown; v: unknown }>(SELECT, [], {
      frameRows: 1000,
    })) {
      frames++;
      for (const row of frame.rows()) {
        // Every row in order, every one from the snapshot the cursor opened on.
        expect(Number(row.id)).toBe(expectedId++);
        expect(Number(row.v)).toBe(0);
        rows++;
      }
      const t = Date.now();
      await db.execute("UPDATE u SET v = v + 1 WHERE id = 7").catch((error: unknown) => {
        errors.push(error);
      });
      expect(Date.now() - t).toBeLessThan(QUICK_MS);
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  expect(errors).toEqual([]);
  expect(rows).toBe(ROWS);
  expect(frames).toBeGreaterThanOrEqual(ROWS / 1000);
  // Every UPDATE committed, one per frame.
  expect(await v7(db)).toBe(frames);
  expect(Date.now() - started).toBeLessThan(LOOP_MS);
});

it("a batch insert, a callback transaction, DDL and session BEGIN/COMMIT all run inside the loop", async () => {
  const { db } = await setup();
  const seen: number[] = [];
  let frame = 0;
  const loop = (async () => {
    for await (const rows of db.cursor<{ id: unknown; v: unknown }>(SELECT, [], {
      frameRows: 1000,
    })) {
      for (const row of rows.rows())
        if (Number(row.id) === 7 || Number(row.id) > ROWS) seen.push(Number(row.v));
      switch (frame++) {
        case 0:
          // A batch write (session 0, outside any transaction).
          await db.insert("u", [{ id: ROWS + 1, v: 1, note: "batch" }]);
          break;
        case 1:
          // A callback transaction (its own session).
          await db.transaction(async (tx) => {
            await tx.execute("UPDATE u SET v = v + 10 WHERE id = 7");
            await tx.execute("INSERT INTO u VALUES ($1, 2, 'tx')", [ROWS + 2]);
          });
          break;
        case 2:
          // DDL on the cursor's own session.
          await db.execute("CREATE TABLE side(id INTEGER PRIMARY KEY)");
          await db.execute("INSERT INTO side VALUES (1)");
          break;
        case 3:
          // A transaction opened on the cursor's own session, then committed.
          await db.execute("BEGIN");
          await db.execute("UPDATE u SET v = v + 100 WHERE id = 7");
          await db.execute("COMMIT");
          break;
        case 4:
          // A schema change to the very table the cursor reads.
          await db.execute("ALTER TABLE u ADD COLUMN extra INTEGER");
          break;
      }
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  // The cursor saw only its own snapshot: id 7 at 0, none of the rows inserted beside it.
  expect(seen).toEqual([0]);
  expect(await v7(db)).toBe(110);
  expect(
    (await db.query("SELECT id, v, note FROM u WHERE id > $1 ORDER BY id", [ROWS])).rows(),
  ).toEqual([
    { id: ROWS + 1, v: 1, note: "batch" },
    { id: ROWS + 2, v: 2, note: "tx" },
  ]);
  expect((await db.query("SELECT id FROM side")).rows()).toEqual([{ id: 1 }]);
  expect((await db.query("SELECT extra FROM u WHERE id = 7")).rows()).toEqual([{ extra: null }]);
});

it("two writes issued together inside the loop keep their order", async () => {
  const { db } = await setup();
  let frame = 0;
  const loop = (async () => {
    for await (const rows of db.cursor(SELECT, [], { frameRows: 1000 })) {
      void rows;
      if (frame++ !== 0) continue;
      // Not awaited one by one: the session still runs them in the order they were issued.
      const first = db.execute("INSERT INTO u VALUES ($1, 1, 'first')", [ROWS + 5]);
      const second = db.execute("INSERT INTO u VALUES ($1, 2, 'second')", [ROWS + 5]);
      const third = db.execute("UPDATE u SET note = 'third' WHERE id = $1", [ROWS + 5]);
      second.catch(() => undefined);
      await first;
      await expect(second).rejects.toMatchObject({ sqlState: "23505" });
      await third;
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  expect((await db.query("SELECT v, note FROM u WHERE id = $1", [ROWS + 5])).rows()).toEqual([
    { v: 1, note: "third" },
  ]);
});

it("breaking out of the loop after a write closes the cursor and releases its resources", async () => {
  const { owner, db, protocol } = await setup();
  // Every snapshot the write path pins from here on: the cursor's, the writes', the reads'.
  const pinned: Array<{ readonly released: boolean }> = [];
  const path = owner.core.harness.path;
  const pin = path.pin.bind(path);
  vi.spyOn(path, "pin").mockImplementation((options) => {
    const snapshot = pin(options);
    pinned.push(snapshot);
    return snapshot;
  });
  let frames = 0;
  const loop = (async () => {
    for await (const rows of db.cursor(SELECT, [], { frameRows: 1000 })) {
      void rows;
      await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
      if (++frames === 3) break;
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  // The owner holds nothing for the closed cursor: no snapshot pin, no unreleased frame (checked
  // before any buffered read, whose last frame the client releases later), no client-side pin.
  const deadline = Date.now() + QUICK_MS;
  while (pinned.some((snapshot) => !snapshot.released) && Date.now() < deadline)
    await new Promise((resolve) => setTimeout(resolve, 10));
  expect(pinned.length).toBeGreaterThan(0);
  expect(pinned.filter((snapshot) => !snapshot.released)).toEqual([]);
  expect(owner.server.stats.outstandingFrames).toBe(0);
  expect(protocol.hasPins).toBe(false);
  expect(await v7(db)).toBe(3);
  // A later write and a full read still run promptly.
  await within(db.execute("UPDATE u SET v = v + 1 WHERE id = 7"), QUICK_MS, "a later write");
  expect(await v7(db)).toBe(4);
  const count = await within(db.query("SELECT count(*) AS n FROM u"), QUICK_MS, "a later read");
  expect(Number((count.rows()[0] as { n: unknown }).n)).toBe(ROWS);
  await within(db.close(), QUICK_MS, "close");
});

it("DROP TABLE inside the loop: the cursor still reads every row of its snapshot", async () => {
  const { db } = await setup();
  let rows = 0,
    frame = 0;
  const loop = (async () => {
    for await (const result of db.cursor(SELECT, [], { frameRows: 1000 })) {
      rows += result.rows().length;
      if (frame++ === 0) await db.execute("DROP TABLE u");
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  expect(rows).toBe(ROWS);
  await expect(db.query("SELECT 1 FROM u")).rejects.toMatchObject({ sqlState: "42P01" });
});

it("a cursor queued behind the DDL it depends on still releases its session", async () => {
  const { db } = await setup();
  // Not awaited: the cursor arrives while the ALTER is queued, so it does not plan yet (no
  // column \`extra\`); it plans when its turn comes, outside a transaction, and detaches then.
  const ddl = db.execute("ALTER TABLE u ADD COLUMN extra INTEGER");
  let frames = 0;
  const loop = (async () => {
    for await (const rows of db.cursor("SELECT id, v, note, extra FROM u ORDER BY id", [], {
      frameRows: 1000,
    })) {
      void rows;
      frames++;
      await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    }
  })();
  await within(loop, LOOP_MS, "the cursor loop");
  await ddl;
  expect(await v7(db)).toBe(frames);
});

it("inside a transaction, a statement behind a cursor waiting for its caller is refused at once", async () => {
  const { db } = await setup();
  const started = Date.now();
  const outcome = db.transaction(async (tx) => {
    for await (const rows of tx.cursor(SELECT, [], { frameRows: 1000 })) {
      void rows;
      await tx.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    }
  });
  await expect(within(outcome, QUICK_MS, "the transaction")).rejects.toThrow(REFUSED);
  expect(Date.now() - started).toBeLessThan(QUICK_MS);
  // Refused before it ran, and the transaction rolled back.
  expect(await v7(db)).toBe(0);
});

it("inside a transaction, the refusal runs nothing: read the cursor to its end, then write", async () => {
  const { db } = await setup();
  await db.execute("BEGIN");
  await db.execute("UPDATE u SET v = 50 WHERE id = 7");
  let rows = 0,
    refused = 0;
  const seen: number[] = [];
  for await (const result of db.cursor<{ id: unknown; v: unknown }>(SELECT, [], {
    frameRows: 1000,
  })) {
    for (const row of result.rows()) if (Number(row.id) === 7) seen.push(Number(row.v));
    rows += result.rows().length;
    if (refused === 0) {
      await expect(
        within(db.execute("UPDATE u SET v = v + 1 WHERE id = 7"), QUICK_MS, "the refusal"),
      ).rejects.toThrow(REFUSED);
      refused++;
    }
  }
  expect(rows).toBe(ROWS);
  // The cursor saw its transaction's own write; the refused UPDATE neither ran nor failed it.
  expect(seen).toEqual([50]);
  await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
  await db.execute("COMMIT");
  expect(await v7(db)).toBe(51);
});

it("inside a transaction, a statement behind a cursor that fits its window waits and runs in order", async () => {
  const { db } = await setup(200);
  const seen: number[] = [];
  let frames = 0;
  await within(
    db.transaction(async (tx) => {
      for await (const result of tx.cursor<{ id: unknown; v: unknown }>(SELECT, [], {
        frameRows: 50,
      })) {
        frames++;
        for (const row of result.rows()) if (Number(row.id) === 7) seen.push(Number(row.v));
        await tx.execute("UPDATE u SET v = v + 1 WHERE id = 7");
      }
    }),
    QUICK_MS,
    "the transaction",
  );
  // The first UPDATE waited for the cursor to end: the cursor saw none of them.
  expect(seen).toEqual([0]);
  expect(frames).toBeGreaterThanOrEqual(4);
  expect(await v7(db)).toBe(frames);
});

it("a row-locking cursor holds its session: a write behind it is refused at once", async () => {
  const { db } = await setup();
  const loop = (async () => {
    for await (const rows of db.cursor(`${SELECT} FOR UPDATE`, [], { frameRows: 1000 })) {
      void rows;
      await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    }
  })();
  await expect(within(loop, QUICK_MS, "the cursor loop")).rejects.toThrow(REFUSED);
  // Refused before it ran: an autocommit UPDATE that ran would have committed.
  expect(await v7(db)).toBe(0);
  await within(db.execute("UPDATE u SET v = v + 1 WHERE id = 7"), QUICK_MS, "a later write");
  expect(await v7(db)).toBe(1);
});

it("breaking out of a transaction's cursor ends its statement before the next one starts", async () => {
  const { owner, db } = await setup();
  // The cursor's statement ends a little after its cancellation settles (as on a loaded worker):
  // the session's next request must still wait for it. The composed engine prepares every plan
  // it runs (owner/compose.ts); not on the owner interface.
  const engine = owner.engine as unknown as { prepare(plan: PhysicalPlan): PreparedPlan };
  const prepare = engine.prepare.bind(engine);
  let delayed = false;
  vi.spyOn(engine, "prepare").mockImplementation((plan) => {
    const prepared = prepare(plan);
    if (delayed || plan.root.op === "modify") return prepared;
    delayed = true;
    return {
      ...prepared,
      execute(options) {
        const execution = prepared.execute(options);
        return {
          ...execution,
          executed: execution.executed.catch(async (error: unknown) => {
            await new Promise((resolve) => setTimeout(resolve, 200));
            throw error;
          }),
        };
      },
    };
  });
  let error: unknown = null;
  await db
    .transaction(async (tx) => {
      for await (const rows of tx.cursor(SELECT, [], { frameRows: 1000 })) {
        void rows;
        break;
      }
      await tx.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    })
    .catch((caught: unknown) => {
      error = caught;
    });
  expect(delayed).toBe(true);
  // The next statement never overlaps the closed cursor's statement (write/transaction.ts: one
  // statement at a time). Whether an early close aborts the transaction is compose.ts's call
  // (it does today); either way it is not this race.
  expect(String(error)).not.toMatch(/previous statement has not ended/u);
});
