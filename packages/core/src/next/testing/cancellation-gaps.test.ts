/**
 * Cancellation and close where main left a caller or a close waiting (#83b, from the #83 round 5
 * review; main has them all). Law: the lead's ruling on #83 (a cancelled request is answered
 * promptly with the caller's reason until its commit begins, and opens nothing), the owner's
 * close (it resolves with every byte back: memory/governor.ts rule 8), and the client protocol
 * (every request gets one reply).
 *
 * - A BEGIN or SET TRANSACTION READ WRITE cancelled while merges hold writers back is answered at
 *   once; the merge goes on, and the session is left as it was (idle, or the read-only
 *   transaction failed). Main answered with success once the merge ended and left the session
 *   writable.
 * - Owner close after a successful INSERT … RETURNING waits for its RETURNING spool's close. Main
 *   resolved with 2,657,344 B charged and `Run.cleaned` pending.
 * - An INSERT, SELECT or COMMIT cancelled while queued behind a paused cursor on its session is
 *   answered at once, and the queue skips it. Main kept it pending until the cursor closed.
 * - A read cancelled while its delivery waits for another statement's log append is answered at
 *   once; the append goes on. Main kept it pending until the append finished.
 */
import { expect, it, vi } from "vitest";
import type { Run } from "../owner/engine.js";
import { MemorySpillFile } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { WritePathImpl } from "../write/engine.js";
import * as merger from "../write/merge.js";
import { autocommit, batch, ints } from "../write/test-support.js";
import { setup } from "./live-runtime.test-support.js";

const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

it.each(["BEGIN", "SET TRANSACTION READ WRITE"])(
  "a cancelled %s waiting on merge backpressure is answered with its reason and opens nothing",
  async (sql) => {
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its class
    const open = WritePathImpl.open;
    vi.spyOn(WritePathImpl, "open").mockImplementation((options) =>
      open.call(WritePathImpl, {
        ...options,
        tuning: {
          ...options.tuning,
          memtableRows: 8,
          merges: { fanIn: 3, stallRuns: 3, sliceEntries: 1 },
        },
      }),
    );
    const o = await setup();
    const gate = deferred();
    const seen = { merging: false, entered: false, armed: false };
    try {
      await o.client.query("CREATE TABLE t(id INT PRIMARY KEY)");
      const merge = merger.mergeRuns;
      vi.spyOn(merger, "mergeRuns").mockImplementation(async (...args) => {
        seen.merging = true;
        await gate.promise;
        return merge(...args);
      });
      const id = o.h.path.catalog.tableByName("t")?.id;
      if (id === undefined) throw new Error("table t");
      // Read through a call: the spy sets it between turns.
      const merging = () => seen.merging;
      for (let rows = 0; rows < 80 && !merging(); rows += 8) {
        const ids = Array.from({ length: 8 }, (_, i) => rows + i);
        await autocommit(o.h.path, (s) => s.table(id).insert(batch(ints(ids)), null));
        for (let i = 0; i < 250 && !merging(); i++) await turn();
      }
      expect(seen.merging, "a merge is held").toBe(true);
      if (sql.startsWith("SET")) await o.client.query("BEGIN READ ONLY");
      const begin = o.h.path.begin.bind(o.h.path);
      o.h.path.begin = (...args) => {
        if (seen.armed) seen.entered = true;
        return begin(...args);
      };
      const stop = new AbortController(),
        reason = new Error("merge wait cancel");
      seen.armed = true;
      const state: { outcome: unknown } = { outcome: "pending" };
      const request = o.client.query(sql, [], { signal: stop.signal }).then(
        () => (state.outcome = "ok"),
        (error: unknown) => (state.outcome = error),
      );
      for (let i = 0; i < 2000 && !seen.entered; i++) await turn();
      for (let i = 0; i < 200; i++) await turn();
      stop.abort(reason);
      for (let i = 0; i < 2000 && state.outcome === "pending"; i++) await turn();
      const early = state.outcome;
      gate.resolve();
      await request;
      // The session after: idle for BEGIN (nothing opened), the read-only transaction failed for
      // SET (the statement failed inside it), never a transaction holding the writer.
      const after = await o.client.query("SELECT 1").then(
        (result) => result.summary.transaction,
        (error: unknown) =>
          (error as { sqlState?: string }).sqlState === "25P02" ? "failed" : String(error),
      );
      if (after !== "idle") await o.client.query("ROLLBACK");
      expect(early, "answered with the caller's reason while the merge waits").toBe(reason);
      expect(after, "nothing opened").toBe(sql === "BEGIN" ? "idle" : "failed");
    } finally {
      gate.resolve();
      vi.restoreAllMocks();
      await o.close();
    }
  },
);

it("owner close after a successful INSERT … RETURNING waits for its spool's close", async () => {
  const gate = deferred();
  const seen: { active: boolean; blocked: boolean; run: Run | null } = {
    active: false,
    blocked: false,
    run: null,
  };
  const o = await setup(undefined, (engine) => {
    const open = engine.openSession.bind(engine);
    engine.openSession = (...args) => {
      const session = open(...args),
        start = session.run.bind(session);
      session.run = (...params) => {
        const run = start(...params);
        if (seen.active) seen.run = run;
        return run;
      };
      return session;
    };
  });
  let closing: Promise<void> | undefined;
  try {
    await o.client.query("CREATE TABLE t(id INT)");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
    const close = MemorySpillFile.prototype.close;
    vi.spyOn(MemorySpillFile.prototype, "close").mockImplementation(async function (
      this: MemorySpillFile,
    ) {
      if (seen.run?.reachedCommit === true && !seen.blocked) {
        seen.blocked = true;
        await gate.promise;
      }
      return close.call(this);
    });
    seen.active = true;
    const caller = new AbortController();
    const request = o.client
      .query("INSERT INTO t SELECT g FROM generate_series(1, 256) g RETURNING id", [], {
        signal: caller.signal,
      })
      .then(
        (result) => result.rows().length,
        (error: unknown) => String(error),
      );
    for (let i = 0; i < 20000 && !seen.blocked; i++) await turn();
    expect(seen.blocked, "the spool's close is held after the commit").toBe(true);
    caller.abort(new Error("post-commit abort"));
    const state: { atClose: number | null } = { atClose: null };
    closing = o.close().then(() => {
      state.atClose = o.h.governor.usedBytes;
    });
    for (let i = 0; i < 2000 && state.atClose === null; i++) await turn();
    const early = state.atClose;
    gate.resolve();
    await request;
    await closing;
    expect(early, "the close waits for the outstanding spool close").toBeNull();
    expect(state.atClose).toBe(0);
  } finally {
    gate.resolve();
    vi.restoreAllMocks();
    await (closing ?? o.close());
  }
});

it.each(["INSERT INTO t VALUES (7)", "SELECT count(*) FROM t", "COMMIT"])(
  "a cancelled %s queued behind a paused cursor is answered before the cursor closes",
  async (sql) => {
    const o = await setup();
    try {
      await o.client.query("CREATE TABLE t(id INT)");
      await o.client.query("BEGIN");
      o.client.liveness(true);
      const cursor = o.client.cursor("SELECT g FROM generate_series(1, 10000) g", [], {
        windowBytes: 256,
        frameRows: 1,
      });
      expect((await cursor.frames.next()).done).toBe(false);
      const stop = new AbortController(),
        reason = new Error("queued cancel");
      const state: { outcome: unknown } = { outcome: "pending" };
      const call = o.client.query(sql, [], { signal: stop.signal }).then(
        () => (state.outcome = "ok"),
        (error: unknown) => (state.outcome = error),
      );
      await turn();
      stop.abort(reason);
      for (let i = 0; i < 2000 && state.outcome === "pending"; i++) await turn();
      const early = state.outcome;
      await cursor.frames.return?.();
      await call;
      await o.client.query("ROLLBACK");
      expect(early, "answered before the unrelated cursor closes").toBe(reason);
    } finally {
      await o.close();
    }
  },
);

it.each([1, 300])(
  "a %i-row read cancelled while its delivery waits for another write's log append is answered at once",
  async (n) => {
    const o = await setup();
    const gate = deferred();
    const seen = { appendHeld: false, waiting: false, began: false };
    let writer: Promise<unknown> | undefined;
    try {
      await o.client.query("CREATE TABLE t(id INT)");
      // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver
      const append = FileStoreSession.prototype.appendLog;
      vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
        this: FileStoreSession,
        ...args: Parameters<FileStoreSession["appendLog"]>
      ) {
        seen.appendHeld = true;
        await gate.promise;
        return append.apply(this, args);
      });
      const held = () => seen.appendHeld;
      writer = o.client.query(
        `INSERT INTO t SELECT g FROM generate_series(1, ${String(n)}) g`,
        [],
        {
          session: 1,
        },
      );
      writer.catch(() => undefined);
      for (let i = 0; i < 20000 && !held(); i++) await turn();
      expect(held(), "the write's append is held").toBe(true);
      void o.client.query("BEGIN").then(() => {
        seen.began = true;
      });
      const began = () => seen.began;
      for (let i = 0; i < 20000 && !began(); i++) await turn();
      expect(began(), "the reader's transaction is open").toBe(true);
      const durable = o.engine.durable.bind(o.engine);
      o.engine.durable = (lsn) => {
        const wait = durable(lsn);
        if (wait !== null) seen.waiting = true;
        return wait;
      };
      const stop = new AbortController(),
        reason = new Error("cancel reader");
      const state: { outcome: unknown } = { outcome: "pending" };
      const reader = o.client
        .query("SELECT id FROM t", [], { windowBytes: 256, signal: stop.signal })
        .then(
          () => (state.outcome = "rows"),
          (error: unknown) => (state.outcome = error),
        );
      const waiting = () => seen.waiting;
      for (let i = 0; i < 20000 && !waiting() && state.outcome === "pending"; i++) await turn();
      expect(waiting(), "the read's delivery waits for the append").toBe(true);
      stop.abort(reason);
      for (let i = 0; i < 2000 && state.outcome === "pending"; i++) await turn();
      const early = state.outcome;
      gate.resolve();
      await Promise.all([reader, writer]);
      await o.client.query("ROLLBACK");
      vi.restoreAllMocks();
      await o.changeOwner();
      expect((await o.client.query("SELECT id FROM t")).rows(), "the write's rows").toHaveLength(n);
      expect(early, "answered before the other write's append finished").toBe(reason);
    } finally {
      gate.resolve();
      await writer?.catch(() => undefined);
      vi.restoreAllMocks();
      await o.close();
    }
    expect(o.h.governor.usedBytes).toBe(0);
  },
);
