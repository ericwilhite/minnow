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
 * A cursor outside a transaction therefore releases its session once it has started, and it
 * does not hold the client's outstanding-request window either (owner/sequence.ts "Rules"): a loop
 * may run any number of statements, not 255. A cursor that holds its session (inside a
 * transaction, where statements cannot overlap, or a row-locking or volatile one, which the owner
 * does not detach) keeps strict order. Inside a transaction a request on the session is refused
 * with a TypeError, nothing of it run, until the caller closes the cursor or reads it to its end,
 * whether the cursor has 4 rows or 50,000 (client.ts `#heldBy`); outside one, the owner refuses
 * it when the cursor waits for its caller (a full window of frames not taken). ROLLBACK is the
 * exception: as in PostgreSQL, it ends the transaction and closes its cursors, at once, and the
 * session takes statements again, as it does after the idle timeout ends the transaction.
 *
 * Closing a cursor early (`break`, `close()`) is PostgreSQL's `CLOSE`: it ends the cursor's
 * statement normally and does not abort the transaction. An `AbortSignal` cancel still does
 * (57014, then 25P02).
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

async function setup(rows = ROWS, transactionIdleTimeoutMs = 60_000) {
  const owner = await publicOwner({ transactionIdleTimeoutMs });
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
  return { owner, db, protocol, port: channel.port1 };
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

const REFUSED_TEXT = "cursor is still open. Inside a transaction";
const REFUSED = /cursor is still open\. Inside a transaction/u;
const refusedBy = (error: unknown): boolean =>
  error instanceof TypeError && error.message.includes(REFUSED_TEXT);

const v7 = async (db: MinnowDatabaseClient) =>
  Number(((await db.query("SELECT v FROM u WHERE id = 7")).rows()[0] as { v: unknown }).v);
const v3 = async (db: MinnowDatabaseClient) =>
  Number(((await db.query("SELECT v FROM u WHERE id = 3")).rows()[0] as { v: unknown }).v);

/** Session 0 takes statements again: a query, a write, and a transaction that commits. */
async function sessionClean(db: MinnowDatabaseClient, what: string): Promise<void> {
  expect((await within(db.query("SELECT 1 AS one"), QUICK_MS, what)).rows()).toEqual([{ one: 1 }]);
  await within(db.execute("UPDATE u SET v = v + 1 WHERE id = 1"), QUICK_MS, what);
  await within(db.execute("BEGIN"), QUICK_MS, what);
  await within(db.execute("UPDATE u SET v = v + 1 WHERE id = 1"), QUICK_MS, what);
  expect((await within(db.execute("COMMIT"), QUICK_MS, what)).command).toBe("COMMIT");
  expect(
    Number(((await db.query("SELECT v FROM u WHERE id = 1")).rows()[0] as { v: unknown }).v),
  ).toBe(2);
}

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

it("inside a transaction, a statement behind a cursor that fits its window is refused the same way", async () => {
  // 4 rows: the owner sends the whole result before the caller takes its first frame. Refused all
  // the same, as with 50,000 rows: code tested on a small table behaves as it will on a large one.
  const { db } = await setup(4);
  const outcome = db.transaction(async (tx) => {
    for await (const result of tx.cursor(SELECT, [], { frameRows: 1 })) {
      void result;
      await tx.execute("UPDATE u SET v = v + 1 WHERE id = 3");
    }
  });
  await expect(within(outcome, QUICK_MS, "the transaction")).rejects.toThrow(REFUSED);
  expect(
    Number(((await db.query("SELECT v FROM u WHERE id = 3")).rows()[0] as { v: unknown }).v),
  ).toBe(0);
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
  // statement at a time), and the close did not abort the transaction (PostgreSQL `CLOSE`).
  expect(error).toBeNull();
  expect(await v7(db)).toBe(1);
});

// ---- The outstanding-request window (Fable High, P2) ----

/** Frames of 150 rows: 50,000 rows (about 11 MB, past the 2 MiB window) make 334 of them. */
const SMALL_FRAMES = 150;

it("a loop runs a write in each of 334 frames: an open cursor does not fill the request window", async () => {
  const { db, protocol } = await setup();
  let frames = 0,
    rows = 0;
  const loop = (async () => {
    for await (const frame of db.cursor<{ id: unknown }>(SELECT, [], {
      frameRows: SMALL_FRAMES,
    })) {
      frames++;
      const ids = frame.rows().map((row) => Number(row.id));
      rows += ids.length;
      await db.execute("UPDATE u SET v = v + 1 WHERE id = ANY($1)", [ids]);
    }
  })();
  await within(loop, 4 * LOOP_MS, "the cursor loop");
  // Past MAX_OUTSTANDING_REQUESTS (256): it failed at the 256th statement with RangeError
  // "Outstanding request window is full".
  expect(frames).toBeGreaterThan(300);
  expect(rows).toBe(ROWS);
  const updated = await db.query("SELECT count(*) AS n FROM u WHERE v = 1");
  expect(Number((updated.rows()[0] as { n: unknown }).n)).toBe(ROWS);
  expect(protocol.resolvedThrough).toBeGreaterThan(frames);
});

it("a loop runs a query in each of 334 frames, and the window still bounds concurrent requests", async () => {
  const { db } = await setup();
  let frames = 0,
    concurrent: Array<PromiseSettledResult<unknown>> = [];
  const loop = (async () => {
    for await (const frame of db.cursor(SELECT, [], { frameRows: SMALL_FRAMES })) {
      void frame;
      frames++;
      expect((await db.query("SELECT 1 AS one")).rows()).toEqual([{ one: 1 }]);
      if (frames === 300)
        // 300 requests in flight at once, beside the cursor: more than the window holds.
        concurrent = await Promise.allSettled(
          Array.from({ length: 300 }, () => db.query("SELECT 1 AS one")),
        );
    }
  })();
  await within(loop, 4 * LOOP_MS, "the cursor loop");
  expect(frames).toBeGreaterThan(300);
  const refused = concurrent.filter((result) => result.status === "rejected");
  expect(concurrent).toHaveLength(300);
  expect(refused.length).toBeGreaterThan(0);
  for (const result of refused)
    expect(result.reason).toMatchObject({
      name: "RangeError",
      message: "Outstanding request window is full",
    });
});

// ---- Closing a cursor early inside a transaction (Fable High, P2) ----

it("break out of a transaction's cursor, then write and commit: the transaction stays open", async () => {
  const { db } = await setup();
  await within(
    db.transaction(async (tx) => {
      for await (const frame of tx.cursor(SELECT, [], { frameRows: 1000 })) {
        void frame;
        break;
      }
      await tx.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    }),
    QUICK_MS,
    "the transaction",
  );
  expect(await v7(db)).toBe(1);
});

it("write, then break out of a large cursor as the transaction's last step: it commits", async () => {
  const { db } = await setup();
  await within(
    db.transaction(async (tx) => {
      await tx.execute("UPDATE u SET v = 5 WHERE id = 7");
      const cursor = tx.cursor(SELECT, [], { frameRows: 1000 });
      for await (const frame of cursor) {
        void frame;
        break;
      }
    }),
    QUICK_MS,
    "the transaction",
  );
  expect(await v7(db)).toBe(5);
});

it("cursor.close() inside db.transaction leaves it open; an unclosed cursor is closed before COMMIT", async () => {
  const { db } = await setup();
  await within(
    db.transaction(async (tx) => {
      const first = tx.cursor(SELECT, [], { frameRows: 1000 });
      await first.next();
      await first.close();
      await tx.execute("UPDATE u SET v = 6 WHERE id = 7");
      // Taken one frame from and left open: the transaction closes it, then commits.
      const second = tx.cursor(SELECT, [], { frameRows: 1000 });
      await second.next();
    }),
    QUICK_MS,
    "the transaction",
  );
  expect(await v7(db)).toBe(6);
});

it("BEGIN; UPDATE; break out of a cursor; COMMIT commits the write", async () => {
  const { db } = await setup();
  await db.execute("BEGIN");
  await db.execute("UPDATE u SET v = 8 WHERE id = 7");
  for await (const frame of db.cursor(SELECT, [], { frameRows: 1000 })) {
    void frame;
    break;
  }
  // Statements run again on the session once the cursor is closed.
  expect(await v7(db)).toBe(8);
  const commit = await within(db.execute("COMMIT"), QUICK_MS, "COMMIT");
  expect(commit.command).toBe("COMMIT");
  expect(await v7(db)).toBe(8);
});

it("in read-only transactions too: break out of a cursor, query on, commit", async () => {
  const { db } = await setup();
  await db.execute("BEGIN READ ONLY");
  for await (const frame of db.cursor(SELECT, [], { frameRows: 1000 })) {
    void frame;
    break;
  }
  expect(await v7(db)).toBe(0);
  expect((await within(db.execute("COMMIT"), QUICK_MS, "COMMIT")).command).toBe("COMMIT");
  const counted = await within(
    db.transaction(
      async (tx) => {
        for await (const frame of tx.cursor(SELECT, [], { frameRows: 1000 })) {
          void frame;
          break;
        }
        return Number(
          ((await tx.query("SELECT count(*) AS n FROM u")).rows()[0] as { n: unknown }).n,
        );
      },
      { readOnly: true },
    ),
    QUICK_MS,
    "the read-only transaction",
  );
  expect(counted).toBe(ROWS);
});

it("a FOR UPDATE cursor closed early inside a transaction leaves it open", async () => {
  const { db } = await setup();
  await within(
    db.transaction(async (tx) => {
      for await (const frame of tx.cursor(`${SELECT} FOR UPDATE`, [], { frameRows: 1000 })) {
        void frame;
        break;
      }
      await tx.execute("UPDATE u SET v = 9 WHERE id = 7");
    }),
    QUICK_MS,
    "the transaction",
  );
  expect(await v7(db)).toBe(9);
});

it("an AbortSignal cancel of a transaction's cursor still aborts the transaction (25P02)", async () => {
  const { db } = await setup();
  const controller = new AbortController();
  let inner: unknown = null;
  const outcome = db.transaction(async (tx) => {
    await tx.execute("UPDATE u SET v = 4 WHERE id = 7");
    await expect(
      (async () => {
        for await (const frame of tx.cursor(SELECT, [], {
          frameRows: 1000,
          signal: controller.signal,
        })) {
          void frame;
          controller.abort();
        }
      })(),
    ).rejects.toBeDefined();
    await tx.execute("UPDATE u SET v = 10 WHERE id = 7").catch((error: unknown) => {
      inner = error;
    });
  });
  await expect(within(outcome, QUICK_MS, "the transaction")).rejects.toBeDefined();
  expect(inner).toMatchObject({ sqlState: "25P02" });
  expect(await v7(db)).toBe(0);
});

// ---- Refusal while a transaction's cursor is open (Fable High, P3) ----

it("a 4-row and a 50,000-row transaction cursor refuse a statement in the loop alike, then commit", async () => {
  for (const rows of [4, ROWS]) {
    const { db } = await setup(rows);
    const outcomes: string[] = [];
    await within(
      db.transaction(async (tx) => {
        for await (const frame of tx.cursor(SELECT, [], { frameRows: 1 })) {
          void frame;
          for (const statement of [
            () => tx.execute("UPDATE u SET v = v + 1 WHERE id = 3"),
            () => tx.query("SELECT 1"),
            () => tx.cursor("SELECT 1").next(),
          ])
            await statement().then(
              () => outcomes.push("ran"),
              (error: unknown) => outcomes.push(refusedBy(error) ? "refused" : "other"),
            );
          break;
        }
        // Closed by the break: the transaction goes on, and commits.
        await tx.execute("UPDATE u SET v = v + 1 WHERE id = 3");
      }),
      QUICK_MS,
      "the transaction",
    );
    expect(outcomes, `${String(rows)} rows`).toEqual(["refused", "refused", "refused"]);
    expect(
      Number(((await db.query("SELECT v FROM u WHERE id = 3")).rows()[0] as { v: unknown }).v),
    ).toBe(1);
  }
});

it("after BEGIN, a 4-row cursor refuses statements until read to its end; then COMMIT", async () => {
  const { db } = await setup(4);
  await db.execute("BEGIN");
  let refused = 0,
    frames = 0;
  for await (const frame of db.cursor(SELECT, [], { frameRows: 1 })) {
    void frame;
    frames++;
    await db.execute("UPDATE u SET v = v + 1 WHERE id = 3").catch((error: unknown) => {
      if (refusedBy(error)) refused++;
    });
  }
  expect(frames).toBe(4);
  expect(refused).toBe(4);
  await db.execute("UPDATE u SET v = v + 1 WHERE id = 3");
  expect((await db.execute("COMMIT")).command).toBe("COMMIT");
  expect(
    Number(((await db.query("SELECT v FROM u WHERE id = 3")).rows()[0] as { v: unknown }).v),
  ).toBe(1);
});

it("ROLLBACK is never refused behind an open transaction cursor", async () => {
  const { db } = await setup(4);
  await db.execute("BEGIN");
  await db.execute("UPDATE u SET v = 2 WHERE id = 3");
  const cursor = db.cursor(SELECT, [], { frameRows: 1 });
  await cursor.next();
  expect((await within(db.execute("ROLLBACK"), QUICK_MS, "ROLLBACK")).command).toBe("ROLLBACK");
  await cursor.close();
  expect(
    Number(((await db.query("SELECT v FROM u WHERE id = 3")).rows()[0] as { v: unknown }).v),
  ).toBe(0);
});

// ---- Volatile cursors (Astra High, P3; Fable High, P3) ----

it("a cursor calling random() holds its session: the refusal says why", async () => {
  const { db } = await setup();
  const loop = (async () => {
    for await (const frame of db.cursor("SELECT id, note, random() AS r FROM u ORDER BY id", [], {
      frameRows: 1000,
    })) {
      void frame;
      await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    }
  })();
  const refusal = await within(loop, QUICK_MS, "the cursor loop").then(
    () => null,
    (error: unknown) => error,
  );
  expect(refusal).toBeInstanceOf(TypeError);
  expect((refusal as Error).message).toMatch(/volatile function \(random\(\)/u);
  expect((refusal as Error).message).toMatch(/FOR UPDATE/u);
  expect(await v7(db)).toBe(0);
});

it("a cursor cannot call nextval(): a cursor is a read (25006)", async () => {
  const { db } = await setup(4);
  await db.execute("CREATE SEQUENCE s");
  const cursor = db.cursor("SELECT id, nextval('s') AS n FROM u ORDER BY id");
  await expect(cursor.next()).rejects.toMatchObject({ sqlState: "25006" });
  await cursor.close();
  // Nothing holds the session afterwards.
  expect((await db.execute("SELECT nextval('s') AS n")).rows()).toEqual([{ n: 1n }]);
});

// ---- ROLLBACK and the end of a transaction release its cursors (Neon P2-1, P2-2; Fable P2) ----

/** What a test reads of a message the client posts to the owner. */
interface WireMessage {
  readonly t?: string;
  readonly target?: number;
  readonly close?: boolean;
}

/** Every message the client posts to the owner on `port`, and a way to add to them. */
function wireTap(port: MessagePort) {
  const sent: WireMessage[] = [];
  const post = port.postMessage.bind(port);
  let after: ((message: WireMessage) => void) | null = null;
  let dropped: ((message: WireMessage) => boolean) | null = null;
  vi.spyOn(port, "postMessage").mockImplementation(
    (message: unknown, transfer?: Transferable[] | StructuredSerializeOptions) => {
      const m = message as WireMessage;
      sent.push(m);
      if (dropped?.(m) === true) return;
      post(message, transfer as Transferable[]);
      after?.(m);
    },
  );
  return {
    sent,
    /** Never delivers the messages `drop` accepts, as an older client would not send them. */
    drop(drop: ((message: WireMessage) => boolean) | null) {
      dropped = drop;
    },
    /** Posts what `make` returns straight after each message, as an older client might. */
    follow(make: (message: WireMessage) => unknown) {
      after = (message) => {
        const extra = make(message);
        if (extra !== undefined) post(extra);
      };
    },
  };
}

it("BEGIN; UPDATE; cursor next(); SQL ROLLBACK or ABORT, unclosed: 4 or 50,000 rows, at once", async () => {
  // PostgreSQL: ROLLBACK ends the transaction and closes its cursors. Never refused, never waiting
  // for the cursor's caller (who waits for the ROLLBACK), and the session takes statements again.
  for (const rows of [4, ROWS])
    for (const end of ["ROLLBACK", "ABORT"]) {
      const what = `${end} behind a ${String(rows)}-row cursor`;
      const { db, protocol } = await setup(rows);
      await db.execute("BEGIN");
      await db.execute("UPDATE u SET v = 2 WHERE id = 3");
      const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
      expect((await cursor.next()).done, what).toBe(false);
      const started = Date.now();
      const ended = await within(db.execute(end), QUICK_MS, what);
      expect(Date.now() - started, what).toBeLessThan(2_000);
      expect(ended.command, what).toBe("ROLLBACK");
      // The ROLLBACK closed the cursor (PostgreSQL `CLOSE`): it ends, and holds nothing.
      expect(await within(cursor.next(), QUICK_MS, what), what).toEqual({
        done: true,
        value: undefined,
      });
      expect(await v3(db), what).toBe(0);
      await sessionClean(db, what);
      expect(protocol.hasPins, what).toBe(false);
    }
});

it("the idle timeout ends a transaction whose 4-row cursor is still open: session 0 goes on", async () => {
  const { db, protocol } = await setup(4, 200);
  const aborted = new Promise<number>((resolve) => {
    protocol.onSessionAborted = resolve;
  });
  await db.execute("BEGIN");
  await db.execute("UPDATE u SET v = 2 WHERE id = 3");
  const cursor = db.cursor(SELECT, [], { frameRows: 1 });
  await cursor.next();
  expect(await within(aborted, QUICK_MS, "the idle timeout")).toBe(0);
  // The transaction is over: the next statement says so (25P03), not that a cursor holds it.
  await expect(db.query("SELECT 1")).rejects.toMatchObject({ sqlState: "25P03" });
  expect((await db.execute("ROLLBACK")).command).toBe("ROLLBACK");
  expect(await v3(db)).toBe(0);
  await sessionClean(db, "after the idle timeout");
  await cursor.close();
});

it("BEGIN, a cursor and COMMIT issued together: COMMIT is refused alike for 4 and 50,000 rows", async () => {
  for (const rows of [4, ROWS]) {
    const what = `${String(rows)} rows`;
    const { db } = await setup(rows);
    const begin = db.execute("BEGIN");
    const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
    const settled = (promise: Promise<unknown>) =>
      promise.then(
        () => "ran",
        (error: unknown) => (refusedBy(error) ? "refused" : error),
      );
    const commit = settled(db.execute("COMMIT"));
    const update = settled(db.execute("UPDATE u SET v = 2 WHERE id = 3"));
    await begin;
    // The cursor runs inside the transaction BEGIN opens: it holds session 0 from the moment it
    // is issued, whatever its size, and nothing behind it runs.
    expect(await commit, what).toBe("refused");
    expect(await update, what).toBe("refused");
    expect((await cursor.next()).done, what).toBe(false);
    await cursor.close();
    await db.execute("UPDATE u SET v = 3 WHERE id = 3");
    expect((await within(db.execute("COMMIT"), QUICK_MS, what)).command, what).toBe("COMMIT");
    expect(await v3(db), what).toBe(3);
    await sessionClean(db, what);
  }
});

it("an autocommit cursor holds nothing: a statement issued beside it runs", async () => {
  for (const rows of [4, ROWS]) {
    const { db } = await setup(rows);
    const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
    // Issued with no transaction open or opening: runs, as it does once the cursor has started.
    await within(db.execute("UPDATE u SET v = 4 WHERE id = 3"), QUICK_MS, "the UPDATE");
    expect((await cursor.next()).done).toBe(false);
    expect(await v3(db)).toBe(4);
    await cursor.close();
  }
});

it("an older client's ROLLBACK behind a 50,000-row cursor it never closed: the owner closes it", async () => {
  // The owner does not rely on the client closing the cursor first: a ROLLBACK arriving behind a
  // transaction's cursor that waits for its caller closes it, and so does one queued before the
  // cursor started streaming.
  const { db, port } = await setup();
  const tap = wireTap(port);
  tap.drop((message) => message.t === "cancel" && message.close === true);
  // The cursor waits for its caller when the ROLLBACK arrives.
  await db.execute("BEGIN");
  await db.execute("UPDATE u SET v = 2 WHERE id = 3");
  const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
  await cursor.next();
  // Past RELEASE_DELAY_MS: the frame taken is released on its own, and the owner fills the window
  // again before the ROLLBACK arrives (a release riding on it would make room first).
  await new Promise((resolve) => setTimeout(resolve, 250));
  const ended = await within(db.execute("ROLLBACK"), QUICK_MS, "ROLLBACK");
  expect(ended.command).toBe("ROLLBACK");
  expect(await v3(db)).toBe(0);
  // The ROLLBACK queues behind a whole-table UPDATE, then the cursor: it is waiting there when the
  // cursor fills its window.
  await db.execute("BEGIN");
  const ahead = db.execute("UPDATE u SET v = v + 1");
  const queued = db.cursor(SELECT, [], { frameRows: 1000 });
  const rollback = db.execute("ROLLBACK");
  await ahead;
  expect((await within(rollback, QUICK_MS, "the queued ROLLBACK")).command).toBe("ROLLBACK");
  await queued.close();
  expect(
    tap.sent.filter((message) => message.t === "cancel" && message.close === true),
  ).toHaveLength(2);
  tap.drop(null);
  expect(await v3(db)).toBe(0);
  await sessionClean(db, "after the older client's ROLLBACKs");
});

// ---- A close after an AbortSignal cancel never undoes the abort (Neon P3-2) ----

/**
 * Inside a transaction, aborts a running cursor with its AbortSignal and closes it at once
 * (`close()`): what the transaction's next statement does.
 */
async function abortThenClose(db: MinnowDatabaseClient): Promise<unknown> {
  const controller = new AbortController();
  let next: unknown = null;
  await db
    .transaction(async (tx) => {
      await tx.execute("UPDATE u SET v = 4 WHERE id = 7");
      const cursor = tx.cursor(SELECT, [], { frameRows: 1000, signal: controller.signal });
      await cursor.next();
      controller.abort(new Error("stop"));
      await cursor.close();
      await tx.execute("UPDATE u SET v = 10 WHERE id = 7").catch((error: unknown) => {
        next = error;
      });
    })
    .catch(() => undefined);
  return next;
}

/**
 * Inside a session-0 transaction, a cursor queued behind a whole-table UPDATE the owner is still
 * running is cancelled (an abort), then closed at once: how its statement ends.
 */
async function abortQueuedThenClose(
  db: MinnowDatabaseClient,
  protocol: ProtocolClient,
): Promise<unknown> {
  await db.execute("BEGIN");
  const ahead = db.execute("UPDATE u SET v = v + 0");
  const cursor = protocol.cursor(SELECT, [], { session: 0, queryOnly: true, frameRows: 1000 });
  protocol.cancel(cursor.seq);
  cursor.close();
  const outcome = await cursor.done.then(
    (summary) => (summary.closedEarly ? "closed" : "done"),
    (error: unknown) => error,
  );
  await ahead;
  await db.execute("ROLLBACK");
  return outcome;
}

it("an AbortSignal cancel, then break or close() at once: the transaction still aborts (25P02)", async () => {
  const { db, protocol } = await setup();
  const controller = new AbortController();
  let inner: unknown = null;
  const outcome = db.transaction(async (tx) => {
    await tx.execute("UPDATE u SET v = 4 WHERE id = 7");
    for await (const frame of tx.cursor(SELECT, [], {
      frameRows: 1000,
      signal: controller.signal,
    })) {
      void frame;
      controller.abort();
      break;
    }
    await tx.execute("UPDATE u SET v = 10 WHERE id = 7").catch((error: unknown) => {
      inner = error;
    });
  });
  await expect(within(outcome, QUICK_MS, "the transaction")).rejects.toBeDefined();
  expect(inner).toMatchObject({ sqlState: "25P02" });
  expect(await v7(db)).toBe(0);
  // close() too: the same as the abort alone.
  expect(await abortThenClose(db)).toMatchObject({ sqlState: "25P02" });
  expect(await v7(db)).toBe(0);
  // A queued cursor: cancelled before it started, as the abort alone ends it, never a clean close.
  expect(await abortQueuedThenClose(db, protocol)).toMatchObject({ name: "CancelledError" });
  await sessionClean(db, "after the aborts");
});

it("after an abort the client sends no close; the owner ignores one that follows anyway", async () => {
  const { db, protocol, port } = await setup();
  const tap = wireTap(port);
  // The client: a close after an abort is never sent (it would turn the abort into a clean close).
  expect(await abortThenClose(db)).toMatchObject({ sqlState: "25P02" });
  expect(await abortQueuedThenClose(db, protocol)).toMatchObject({ name: "CancelledError" });
  const cancels = tap.sent.filter((message) => message.t === "cancel");
  expect(cancels.length).toBeGreaterThanOrEqual(2);
  expect(cancels.filter((message) => message.close === true)).toEqual([]);
  // The owner: an older client's close straight after the abort changes nothing, for a running
  // cursor and for a queued one.
  tap.follow((message) =>
    message.t === "cancel" && message.close === false
      ? { t: "cancel", target: message.target, close: true }
      : undefined,
  );
  expect(await abortThenClose(db)).toMatchObject({ sqlState: "25P02" });
  expect(await abortQueuedThenClose(db, protocol)).toMatchObject({ name: "CancelledError" });
  expect(await v7(db)).toBe(0);
});

it("abort followed by close releases owner frame records with liveness held (no outstandingFrames leak)", async () => {
  // Astra P2 @ 8ab2442e4: suppressing close after abort left posted frame records retained
  // indefinitely on the owner (16 -> 32 -> 48 -> 64 -> 80) when liveness was held.
  const { db, owner, port } = await setup();
  port.postMessage({ t: "liveness", held: true });
  for (let i = 0; i < 5; i++) {
    const err = await abortThenClose(db);
    expect(err).toMatchObject({ sqlState: "25P02" });
    const deadline = performance.now() + 2_000;
    while (owner.server.stats.outstandingFrames > 0 && performance.now() < deadline)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(owner.server.stats.outstandingFrames, `iteration ${String(i)}`).toBe(0);
  }
  await sessionClean(db, "after repeated abort+close cycles");
});

it("automatic ROLLBACK retires public cursor wrappers (no db.shared.cursors leak)", async () => {
  // Astra P2 @ 8ab2442e4: repeating BEGIN -> cursor.next() -> ROLLBACK 25 times left 25 cursor
  // wrappers registered because queue.close() did not invoke clientCursor's retirement callback.
  const { db } = await setup(4);
  const shared = (db as unknown as { shared: { cursors: Set<unknown> } }).shared;
  for (let i = 0; i < 25; i++) {
    await db.execute("BEGIN");
    const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
    const it = cursor[Symbol.asyncIterator]();
    expect((await it.next()).done).toBe(false);
    await db.execute("ROLLBACK");
  }
  expect(shared.cursors.size).toBe(0);
  await sessionClean(db, "after 25 rollback-retired cursors");
});

it("un-awaited multi-statement text in autocommit does not falsely hold session 0", async () => {
  // Fable P3-3 @ 8ab2442e4: multi-statement text is rejected with 42601 by the planner and can
  // never open a transaction, so it must not cause a same-tick cursor to refuse an autocommit write.
  const { db } = await setup(4);
  const bad = db.execute("SELECT 1; SELECT 2").catch((error: unknown) => error);
  const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
  const write = db.execute("UPDATE u SET v = v + 1 WHERE id = 3");
  await expect(bad).resolves.toMatchObject({ sqlState: "42601" });
  await expect(write).resolves.toBeDefined();
  await cursor.close();
  expect(await v3(db)).toBe(1);
});

it("terminal abort followed by ROLLBACK without draining or cursor.close() releases owner frame records", async () => {
  // Astra P2 @ 7d70d4d41 & Fable P3-A @ ac8d5b7e3: aborting a streaming transaction cursor while
  // unread frames sit in the owner's window, never calling iter.next() again to drain them, and
  // issuing ROLLBACK without cursor.close() leaked stream.posted records (16 -> 32 -> 48 -> 64 -> 80)
  // when liveness was held.
  const { db, owner, port } = await setup();
  const shared = (db as unknown as { shared: { cursors: Set<unknown> } }).shared;
  port.postMessage({ t: "liveness", held: true });
  for (let i = 0; i < 5; i++) {
    await db.execute("BEGIN");
    await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    const controller = new AbortController();
    const cursor = db.cursor(SELECT, [], { frameRows: 1000, signal: controller.signal });
    const iter = cursor[Symbol.asyncIterator]();
    expect((await iter.next()).done).toBe(false);
    // Wait until unread frames are buffered in the owner's posted window before aborting.
    const fillDeadline = performance.now() + 2_000;
    while (owner.server.stats.outstandingFrames === 0 && performance.now() < fillDeadline)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(owner.server.stats.outstandingFrames, `buffered iteration ${String(i)}`).toBeGreaterThan(
      0,
    );
    controller.abort();
    // Do NOT drain iter.next() here — wait for the aborted transaction to reach 25P02 directly.
    let failed: unknown = undefined;
    const abortDeadline = performance.now() + 5_000;
    while (performance.now() < abortDeadline) {
      failed = await db.execute("SELECT 1").catch((error: unknown) => error);
      if ((failed as { sqlState?: string } | undefined)?.sqlState === "25P02") break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(failed).toMatchObject({ sqlState: "25P02" });
    await db.execute("ROLLBACK");
    const deadline = performance.now() + 2_000;
    while (owner.server.stats.outstandingFrames > 0 && performance.now() < deadline)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(owner.server.stats.outstandingFrames, `iteration ${String(i)}`).toBe(0);
    expect(shared.cursors.size, `wrappers iteration ${String(i)}`).toBe(0);
    // Calling iter.next() after abort observes AbortError without leaving any frame records behind.
    let terminal: unknown = undefined;
    try {
      await iter.next();
    } catch (error) {
      terminal = error;
    }
    expect(terminal).toBeDefined();
    expect((terminal as { name?: string }).name).toBe("AbortError");
    expect(owner.server.stats.outstandingFrames, `post-next iteration ${String(i)}`).toBe(0);
  }
  expect(await v7(db)).toBe(0);
  await sessionClean(db, "after terminal abort + ROLLBACK without close()");
});

it("server releases cancelled-stream posted frames even when client release messages are suppressed", async () => {
  // Fable P3 @ 9e2825fff: pin server.ts cancelled-stream release independently of client.ts #fail
  // by dropping outgoing client "release" messages on the port after frames are buffered.
  const { db, owner, port } = await setup();
  port.postMessage({ t: "liveness", held: true });
  const post = port.postMessage.bind(port);
  let dropRelease = false;
  port.postMessage = ((message: unknown, transfer?: Transferable[]) => {
    if (
      dropRelease &&
      typeof message === "object" &&
      message !== null &&
      (message as { t?: unknown }).t === "release"
    ) {
      return;
    }
    return transfer === undefined ? post(message) : post(message, transfer);
  }) as typeof port.postMessage;
  try {
    await db.execute("BEGIN");
    await db.execute("UPDATE u SET v = v + 1 WHERE id = 7");
    const controller = new AbortController();
    const cursor = db.cursor(SELECT, [], { frameRows: 1000, signal: controller.signal });
    const iter = cursor[Symbol.asyncIterator]();
    expect((await iter.next()).done).toBe(false);
    const fillDeadline = performance.now() + 2_000;
    while (owner.server.stats.outstandingFrames === 0 && performance.now() < fillDeadline)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(owner.server.stats.outstandingFrames).toBeGreaterThan(0);
    dropRelease = true;
    controller.abort();
    let failed: unknown = undefined;
    const abortDeadline = performance.now() + 5_000;
    while (performance.now() < abortDeadline) {
      failed = await db.execute("SELECT 1").catch((error: unknown) => error);
      if ((failed as { sqlState?: string } | undefined)?.sqlState === "25P02") break;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    expect(failed).toMatchObject({ sqlState: "25P02" });
    await db.execute("ROLLBACK");
    const deadline = performance.now() + 2_000;
    while (owner.server.stats.outstandingFrames > 0 && performance.now() < deadline)
      await new Promise((resolve) => setTimeout(resolve, 10));
    expect(owner.server.stats.outstandingFrames).toBe(0);
  } finally {
    port.postMessage = post;
  }
  await sessionClean(db, "after server-side cancelled-stream release");
});

it("a raw queryOnly ROLLBACK behind a full-window cursor is refused without closing the holder", async () => {
  // Fable P3-C / Neon P3-2: an older/raw wire client sending queryOnly: true ROLLBACK must not
  // trigger #endHolderForRollback before the server refuses the statement.
  const { db, owner, port } = await setup();
  const post = port.postMessage.bind(port);
  let intercept = false;
  let capturedBefore = 0;
  let droppedCancel: unknown = null;
  vi.spyOn(port, "postMessage").mockImplementation(
    (message: unknown, transfer?: Transferable[] | StructuredSerializeOptions) => {
      const m = message as { t?: string; close?: boolean; text?: string };
      if (intercept && m.t === "cancel" && m.close === true) {
        droppedCancel = message;
        return;
      }
      if (intercept && m.t === "statement" && m.text === "ROLLBACK") {
        capturedBefore = owner.server.stats.outstandingFrames;
        post({ ...(message as Record<string, unknown>), queryOnly: true });
        return;
      }
      post(message, transfer as Transferable[]);
    },
  );
  await db.execute("BEGIN");
  const cursor = db.cursor(SELECT, [], { frameRows: 1000 });
  const iter = cursor[Symbol.asyncIterator]();
  expect((await iter.next()).done).toBe(false);
  await new Promise((resolve) => setTimeout(resolve, 250));
  intercept = true;
  const err = await db.execute("ROLLBACK").catch((error: unknown) => error);
  intercept = false;
  expect(err).toBeInstanceOf(TypeError);
  expect(capturedBefore).toBeGreaterThan(0);
  expect(owner.server.stats.outstandingFrames).toBe(capturedBefore);
  if (droppedCancel !== null) post(droppedCancel);
  await cursor.close();
  await db.execute("ROLLBACK");
  await sessionClean(db, "after raw queryOnly ROLLBACK");
});
