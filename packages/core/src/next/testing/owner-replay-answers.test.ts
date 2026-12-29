/**
 * A recorded duplicate's answer, against the composed engine (owner/compose.ts) over the write
 * path. The law (owner/protocol.ts "Exactly-once"): a committed duplicate is answered from its
 * ledger record with the first answer's summary (`replayed: true`), and nothing it says may be
 * truer or falser than the first answer was. Reopens go both ways the ledger lives: the log tail
 * (no root covers the commit) and the root's checkpoint (the root covers it).
 */
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { CLIENT_RETRY_WINDOW_MS } from "../format/ledger.js";
import { createLowerer } from "../lower/create.js";
import { composeEngine } from "../owner/compose.js";
import { fromWireError, ownerErrorRegistry, StatementWithoutResultError } from "../owner/errors.js";
import type { OwnerMessage } from "../owner/protocol.js";
import { decodeResult } from "../owner/result.js";
import { OwnerServer } from "../owner/server.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { Harness } from "../write/test-support.js";
import { phaseGate } from "./mutation-owner.test-support.js";
import { raw } from "./owner-harness.js";

const clientId = "c1".repeat(16);
const otherId = "c2".repeat(16);
const setupId = "c3".repeat(16);

function serve(h: Harness, now: () => number = Date.now) {
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    reads: chunkReads,
    spill: new MemorySpillService(),
  });
  const server = new OwnerServer(engine, {
    ownerId: "o",
    epoch: 1,
    build: "t",
    now,
    snapshots: {
      governor: h.governor,
      exportMinimumBytes: 0,
      importGrants: [],
      export: () => Promise.reject(new Error("no export here")),
      async import(source) {
        for await (const chunk of source) void chunk;
      },
    },
  });
  return {
    server,
    engine,
    async close() {
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      await engine.close();
    },
  };
}

type Peer = ReturnType<typeof raw>;
async function done(peer: Peer, seq: number, text: string) {
  peer.deliver(peer.statement(seq, text));
  const answer = await peer.reply(seq);
  if (answer.t !== "done") throw new Error(`${text}: ${JSON.stringify(answer)}`);
  return answer;
}
const summaryOf = (answer: OwnerMessage) => {
  if (answer.t !== "done") throw new Error(JSON.stringify(answer));
  return answer.summary;
};

/**
 * Opens a store, runs `before` on a client, then sends `seq`'s COMMIT and returns its first
 * answer; reopens by the log tail or by a covering checkpoint, and returns the duplicate's answer.
 */
async function commitThenReopen(
  via: "wal" | "checkpoint",
  table: string,
  before: (peer: Peer, setup: Peer) => Promise<void>,
) {
  const h = new Harness("strict", "sim", via === "checkpoint" ? 1 : undefined);
  await h.open();
  let s = serve(h);
  try {
    const peer = raw(s.server, clientId);
    await before(peer, raw(s.server, setupId));
    const commit = peer.statement(90, "COMMIT");
    peer.deliver(commit);
    const first = summaryOf(await peer.reply(90));
    if (first.lsn === null) throw new Error("COMMIT did not commit");
    // A later commit on another client, then a flush: the root then covers the COMMIT.
    if (via === "checkpoint") {
      await done(raw(s.server, otherId), 1, `INSERT INTO ${table} VALUES (7)`);
      await h.path.quiesce();
    }
    await s.close();
    await h.reopen();
    s = serve(h);
    expect(h.path.state().root.globalLsn >= first.lsn).toBe(via === "checkpoint");
    const again = raw(s.server, clientId, 2);
    again.deliver({ ...commit, retry: true });
    return { first, replay: summaryOf(await again.reply(90)) };
  } finally {
    await s.close();
    await h.close();
  }
}

/**
 * A transaction's COMMIT reports the rows it changed per table. The tally is a map with no
 * prototype: a table may be named "constructor" (a count read through an inherited member became
 * "function Object() { … }2", then NaN from the checkpoint's f64) or "__proto__" (a count assigned
 * through the inherited setter vanished). Each place the tally starts afresh is reached in its
 * own transaction of one session: the session's first, the next one after a COMMIT, and one whose
 * ROLLBACK TO restores a savepoint taken before the table was touched. The last is reopened.
 */
it.each([
  ["wal", "constructor"],
  ["checkpoint", "constructor"],
  ["wal", "__proto__"],
  ["checkpoint", "__proto__"],
] as const)("a COMMIT's counts for a table named like a member: %s, %s", async (via, name) => {
  const table = `"${name}"`;
  const entries = (answer: OwnerMessage | { counts: Record<string, number> | null }) => {
    const counts = "t" in answer ? summaryOf(answer).counts : answer.counts;
    return JSON.stringify(Object.entries(counts ?? {}).sort(([a], [b]) => (a < b ? -1 : 1)));
  };
  const earlier: string[] = [];
  const { first, replay } = await commitThenReopen(via, table, async (peer, setup) => {
    // Another client makes the tables: BEGIN is this session's first statement.
    await done(setup, 1, `CREATE TABLE ${table} (k int)`);
    await done(setup, 2, "CREATE TABLE m (k int)");
    await done(peer, 1, "BEGIN");
    await done(peer, 2, `INSERT INTO ${table} VALUES (1), (2)`);
    await done(peer, 3, "INSERT INTO m VALUES (3)");
    earlier.push(entries(await done(peer, 4, "COMMIT")));
    await done(peer, 5, "BEGIN");
    await done(peer, 6, `INSERT INTO ${table} VALUES (4)`);
    earlier.push(entries(await done(peer, 7, "COMMIT")));
    await done(peer, 8, "BEGIN");
    await done(peer, 9, "SAVEPOINT a");
    await done(peer, 10, `INSERT INTO ${table} VALUES (8)`);
    await done(peer, 11, "ROLLBACK TO SAVEPOINT a");
    await done(peer, 12, `INSERT INTO ${table} VALUES (5), (6)`);
    await done(peer, 13, "INSERT INTO m VALUES (9)");
  });
  expect(earlier).toEqual([
    JSON.stringify([
      [name, 2],
      ["m", 1],
    ]),
    JSON.stringify([[name, 1]]),
  ]);
  // The rolled-back row is not counted: 2 rows, not 3.
  const last = JSON.stringify([
    [name, 2],
    ["m", 1],
  ]);
  expect(entries(first)).toBe(last);
  expect(entries(replay)).toBe(last);
  expect(replay.replayed).toBe(true);
});

/**
 * Opens an import on `peer`: a replacement is in progress from delivery (it waits for running
 * requests before it answers) until the returned `abort` (seq + 1).
 */
async function openImport(peer: Peer, seq: number, meanwhile?: () => void) {
  peer.deliver({ ...peer.statement(seq, ""), t: "admin", op: "snapshotImportOpen", args: [] });
  meanwhile?.();
  const opened = await peer.reply(seq);
  if (opened.t !== "value") throw new Error(`no import: ${JSON.stringify(opened)}`);
  return async () => {
    peer.deliver({
      ...peer.statement(seq + 1, ""),
      t: "admin",
      op: "snapshotImportAbort",
      args: [opened.value],
    });
    await peer.reply(seq + 1);
  };
}
const answerOf = (answer: OwnerMessage) =>
  answer.t === "error"
    ? `error ${answer.error.name}`
    : answer.t === "done"
      ? `done ${answer.summary.command} replayed=${String(answer.summary.replayed)}`
      : answer.t;

/**
 * A request past the retry window is expired, whichever way it reaches the owner (format/ledger.ts
 * `admit`: expiry is checked before anything the ledger holds). The same recorded INSERT is resent
 * at the same owner clock, once through ordinary admission and once while another client's import
 * holds the database (the refusal path, which answered from the held outcome).
 */
it.each(["ordinary", "replacement"] as const)(
  "a recorded request past the retry window is expired: %s",
  async (path) => {
    const h = new Harness();
    await h.open();
    let now = Date.now();
    const s = serve(h, () => now);
    try {
      const peer = raw(s.server, clientId),
        other = raw(s.server, otherId);
      await done(peer, 1, "CREATE TABLE m (k int)");
      const write = peer.statement(2, "INSERT INTO m VALUES (7)");
      write.sentAtMs = now;
      peer.deliver(write);
      expect(answerOf(await peer.reply(2))).toBe("done INSERT replayed=false");
      expect(s.engine.ledger.recorded(clientId, 2)?.kind).toBe("committed");
      const abort = path === "replacement" ? await openImport(other, 1) : null;
      now = write.sentAtMs + CLIENT_RETRY_WINDOW_MS + 1;
      peer.replies.length = 0;
      peer.deliver({ ...write, retry: true });
      const answer = answerOf(await peer.reply(2));
      await abort?.();
      expect(answer).toBe("error RequestExpiredError");
    } finally {
      await s.close();
      await h.close();
    }
  },
);

/**
 * A duplicate of a write whose original is still running is never told "nothing took effect"
 * (owner/errors.ts `SnapshotHandleError`): the original may commit. The original INSERT is held in
 * its log append, past the autocommit boundary, while another client opens an import, and the
 * same message is delivered again without `retry`. Before durability (`held`) the duplicate waits
 * for the original and is answered from its outcome; after it (`durable`) it is answered from the
 * ledger at once. Either way: one row, one answer, `INSERT` replayed, and no refusal recorded.
 */
it.each(["held", "durable"] as const)(
  "a duplicate during a replacement while its original commits: %s",
  async (side) => {
    const h = new Harness("strict", "memory");
    await h.open();
    const s = serve(h);
    const gate = phaseGate();
    try {
      const peer = raw(s.server, clientId),
        other = raw(s.server, otherId);
      await done(peer, 1, "CREATE TABLE m (k int)");
      // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver.
      const append = FileStoreSession.prototype.appendLog;
      vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementationOnce(async function (
        this: FileStoreSession,
        ...args
      ) {
        if (side === "held") await gate.wait();
        return append.apply(this, args);
      });
      const write = peer.statement(2, "INSERT INTO m VALUES (10)");
      peer.deliver(write);
      if (side === "held") {
        await gate.entered;
        expect(s.engine.ledger.recorded(clientId, 2)).toBeUndefined();
        expect(s.server.inFlight.has(`${clientId}:2`)).toBe(true);
      } else {
        await peer.reply(2);
        expect(s.engine.ledger.recorded(clientId, 2)?.kind).toBe("committed");
      }
      // The import is reserved at once and waits for W: W's duplicate arrives meanwhile.
      const before = peer.replies.length;
      let early: string[] = [];
      const abort = await openImport(other, 1, () => {
        peer.deliver(write);
        early = peer.replies.slice(before).map(answerOf);
        gate.release();
      });
      const answers = async () => {
        for (let turn = 0; turn < 64; turn++) await new Promise((r) => setImmediate(r));
        return peer.replies
          .filter((m) => "seq" in m && m.seq === 2 && (m.t === "done" || m.t === "error"))
          .map(answerOf);
      };
      const all = await answers();
      await abort();
      // Nothing was answered before the original settled; then the original and its duplicate.
      expect(side === "held" ? early : []).toEqual([]);
      expect(all).toEqual(["done INSERT replayed=false", "done INSERT replayed=true"]);
      expect(s.engine.ledger.recorded(clientId, 2)).toMatchObject({
        kind: "committed",
        counts: { m: 1 },
      });
      const fresh = raw(s.server, setupId);
      fresh.deliver(fresh.statement(1, "SELECT count(*) FROM m"));
      expect(await fresh.reply(1)).toMatchObject({ t: "done", summary: { rowCount: 1 } });
    } finally {
      gate.release();
      vi.restoreAllMocks();
      await s.close();
      await h.close();
    }
  },
);

/**
 * The original's log append fails past its commit boundary while its duplicate waits for it
 * during a replacement, or in its session's queue when the replacement starts. The ledger settles the original without recording it (owner/outcomes.ts
 * `ledgerAction`: a commit that fails after its boundary is unknown until the owner reopens), so
 * the waiting duplicate is answered effect unknown (`SessionLostError`), never "nothing took
 * effect" (`SnapshotHandleError`), which a first sight would get.
 */
it.each(["during", "just before"])(
  "a duplicate %s a replacement whose original's append failed: unknown",
  async (when) => {
    const h = new Harness("strict", "memory");
    await h.open();
    const s = serve(h);
    const gate = phaseGate();
    try {
      const peer = raw(s.server, clientId),
        other = raw(s.server, otherId);
      await done(peer, 1, "CREATE TABLE m (k int)");
      vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementationOnce(async () => {
        await gate.wait();
        throw new Error("the device is gone");
      });
      const write = peer.statement(2, "INSERT INTO m VALUES (10)");
      peer.deliver(write);
      await gate.entered;
      expect(s.server.inFlight.has(`${clientId}:2`)).toBe(true);
      const before = peer.replies.length;
      const steps = [
        () => {
          other.deliver({
            ...other.statement(1, ""),
            t: "admin",
            op: "snapshotImportOpen",
            args: [],
          });
        },
        () => {
          peer.deliver(write);
        },
      ];
      for (const step of when === "during" ? steps : steps.reverse()) step();
      const early = peer.replies.slice(before).map(answerOf);
      gate.release();
      for (let turn = 0; turn < 64; turn++) await new Promise((r) => setImmediate(r));
      const answers = peer.replies
        .filter((m) => "seq" in m && m.seq === 2 && (m.t === "done" || m.t === "error"))
        .map(answerOf);
      expect(early).toEqual([]);
      expect(s.engine.ledger.recorded(clientId, 2)).toBeUndefined();
      // The original's answer, then its duplicate's.
      expect(answers).toEqual(["error SessionLostError", "error SessionLostError"]);
    } finally {
      gate.release();
      vi.restoreAllMocks();
      await s.close();
      await h.close();
    }
  },
);

/**
 * A duplicate of a statement that returned rows inside a transaction that is still open: its
 * rows are not kept, and it is not committed. Its answer says the rows are lost without asserting
 * the write committed (owner/errors.ts `StatementWithoutResultError`, not
 * `CommittedWithoutResultError`); the ROLLBACK after it leaves no row.
 */
it("a provisional RETURNING statement's duplicate does not claim a commit", async () => {
  const h = new Harness();
  await h.open();
  const s = serve(h);
  try {
    const peer = raw(s.server, clientId);
    await done(peer, 1, "CREATE TABLE m (k int)");
    await done(peer, 2, "BEGIN");
    const write = peer.statement(3, "INSERT INTO m VALUES (1), (2) RETURNING k");
    peer.deliver(write);
    expect(summaryOf(await peer.reply(3))).toMatchObject({ command: "INSERT", rowCount: 2 });
    expect(s.engine.ledger.recorded(clientId, 3)).toMatchObject({
      kind: "statement",
      status: "ok",
    });
    peer.replies.length = 0;
    peer.deliver(write);
    const duplicate = await peer.reply(3);
    expect(duplicate).toMatchObject({
      t: "error",
      error: { name: "StatementWithoutResultError" },
    });
    // A client decodes it as the typed error with its counts (owner/errors.ts registry).
    if (duplicate.t !== "error") throw new Error(JSON.stringify(duplicate));
    const decoded = fromWireError(duplicate.error, ownerErrorRegistry);
    expect(decoded).toBeInstanceOf(StatementWithoutResultError);
    expect({ ...(decoded as StatementWithoutResultError).counts }).toEqual({ m: 2 });
    await done(peer, 4, "ROLLBACK");
    expect(summaryOf(await done(peer, 5, "SELECT k FROM m")).rowCount).toBe(0);
  } finally {
    await s.close();
    await h.close();
  }
});

/**
 * A replayed COMMIT says what its first answer said (owner/protocol.ts `StatementSummary`:
 * `rowCount` is a count only for INSERT, UPDATE, DELETE and MERGE, else null). Its counts are the
 * transaction's per-table changes, not its row count. Pinned for the whole summary through both
 * reopens; and the row count of an autocommit DDL statement, whose tag has none either.
 */
it.each(["wal", "checkpoint"] as const)(
  "a replayed COMMIT has no row count: through %s",
  async (via) => {
    const { first, replay } = await commitThenReopen(via, "m", async (peer, setup) => {
      await done(setup, 1, "CREATE TABLE m (k int)");
      await done(peer, 1, "BEGIN");
      await done(peer, 2, "INSERT INTO m VALUES (41), (42)");
    });
    expect(first).toMatchObject({ command: "COMMIT", rowCount: null, counts: { m: 2 } });
    expect(replay).toEqual({ ...first, replayed: true });
  },
);

it("a replayed DDL statement has no row count", async () => {
  const h = new Harness();
  await h.open();
  const s = serve(h);
  try {
    const peer = raw(s.server, clientId);
    const create = peer.statement(1, "CREATE TABLE m (k int)");
    peer.deliver(create);
    const first = summaryOf(await peer.reply(1));
    expect(first).toMatchObject({ command: "CREATE TABLE", rowCount: null });
    peer.replies.length = 0;
    peer.deliver(create);
    // Its counts differ (`{}` from the ledger for `null`): not this pin's concern.
    expect(summaryOf(await peer.reply(1))).toMatchObject({
      command: "CREATE TABLE",
      rowCount: null,
      lsn: first.lsn,
      replayed: true,
    });
  } finally {
    await s.close();
    await h.close();
  }
});

/**
 * A SHOW inside a transaction is a read (format/ledger.ts: reads are at-least-once and run
 * again): its duplicate gets the setting's row again, not a replayed empty result.
 */
it("a SHOW's duplicate inside a transaction returns its row", async () => {
  const h = new Harness();
  await h.open();
  const s = serve(h);
  try {
    const peer = raw(s.server, clientId);
    await done(peer, 1, "BEGIN");
    const show = peer.statement(2, "SHOW timezone");
    const rows = () =>
      peer.replies.flatMap((m) =>
        (m.t === "rows" || m.t === "done") && m.seq === 2 ? m.frames.map((f) => f.rowCount) : [],
      );
    peer.deliver(show);
    expect(summaryOf(await peer.reply(2))).toMatchObject({ command: "SHOW", rowCount: 1 });
    expect(rows()).toEqual([1]);
    peer.replies.length = 0;
    peer.deliver(show);
    expect(summaryOf(await peer.reply(2))).toMatchObject({
      command: "SHOW",
      rowCount: 1,
      replayed: false,
    });
    expect(rows()).toEqual([1]);
  } finally {
    await s.close();
    await h.close();
  }
});

/**
 * A duplicate's answer does not depend on whether it still plans. The owner plans a statement
 * before admission (for its scope and the read bypass) and keeps the error; a duplicate is
 * answered from the ledger before that error is used. Here the table W wrote is dropped before
 * the duplicate arrives, so its text fails to plan, with and without `retry`: by another client
 * after an autocommit W, and by W's own transaction after W (a session-scoped `statement`
 * outcome; the transaction's catalog no longer has the table).
 */
it.each([
  ["autocommit", false],
  ["autocommit", true],
  ["transaction", false],
] as const)("a duplicate whose table was dropped since: %s, retry %s", async (scope, retry) => {
  const h = new Harness();
  await h.open();
  const s = serve(h);
  try {
    const peer = raw(s.server, clientId),
      other = raw(s.server, otherId);
    await done(other, 1, "CREATE TABLE m (k int)");
    await done(other, 2, "CREATE TABLE n (k int)");
    if (scope === "transaction") await done(peer, 1, "BEGIN");
    const write = peer.statement(2, "INSERT INTO n (k) VALUES (12), (13)");
    peer.deliver(write);
    expect(summaryOf(await peer.reply(2))).toMatchObject({ command: "INSERT", rowCount: 2 });
    if (scope === "transaction") await done(peer, 3, "DROP TABLE n");
    else await done(other, 3, "DROP TABLE n");
    peer.replies.length = 0;
    peer.deliver({ ...write, retry });
    const answer = await peer.reply(2);
    expect(answer).toMatchObject({
      t: "done",
      summary: { command: "INSERT", rowCount: 2, counts: { n: 2 }, replayed: true },
    });
    // The duplicate's failed plan did not abort the transaction: it was never admitted to run.
    if (scope === "transaction")
      expect(summaryOf(await done(peer, 4, "SELECT 1")).transaction).toBe("open");
  } finally {
    await s.close();
    await h.close();
  }
});

/**
 * Law: owner/protocol.ts "Exactly-once": a request is known by its client id and its seq, whatever
 * `retry` says. A client sends a write that an owner held to the next owner as new (`Held`); had
 * the first one run it all the same, the next one answers from its record.
 */
it.each(["wal", "checkpoint"] as const)(
  "a write sent again as new to the next owner runs once: %s",
  async (via) => {
    const h = new Harness("strict", "sim", via === "checkpoint" ? 1 : undefined);
    await h.open();
    let s = serve(h);
    try {
      const peer = raw(s.server, clientId);
      await done(peer, 1, "CREATE TABLE m (k int)");
      const insert = peer.statement(2, "INSERT INTO m VALUES (1)");
      peer.deliver(insert);
      const first = summaryOf(await peer.reply(2));
      if (via === "checkpoint") {
        await done(raw(s.server, otherId), 1, "INSERT INTO m VALUES (7)");
        await h.path.quiesce();
      }
      await s.close();
      await h.reopen();
      s = serve(h);
      const again = raw(s.server, clientId, 2);
      expect(insert.retry).toBe(false);
      again.deliver(insert);
      expect(summaryOf(await again.reply(2))).toMatchObject({
        replayed: true,
        rowCount: 1,
        lsn: first.lsn,
      });
      again.deliver(again.statement(3, "SELECT k FROM m WHERE k = 1"));
      expect(summaryOf(await again.reply(3)).rowCount).toBe(1);
    } finally {
      await s.close();
      await h.close();
    }
  },
);

/**
 * A duplicate of a statement inside a transaction (a session-scoped `statement` outcome) answers
 * with the tag and count its first answer had: an UPDATE of 2 rows is `UPDATE 2`, distinct from
 * the request kind and from an INSERT's tag, so a wrong tag on this outcome kind shows. The
 * public `affectedRows` follows the tag (owner/result.ts).
 */
it("a transaction's UPDATE duplicate keeps its tag and count", async () => {
  const h = new Harness();
  await h.open();
  const s = serve(h);
  try {
    const peer = raw(s.server, clientId);
    await done(peer, 1, "CREATE TABLE m (k int)");
    await done(peer, 2, "BEGIN");
    await done(peer, 3, "INSERT INTO m VALUES (1), (2), (5)");
    const update = peer.statement(4, "UPDATE m SET k = k + 10 WHERE k < 3");
    peer.deliver(update);
    const first = summaryOf(await peer.reply(4));
    expect(first).toMatchObject({ command: "UPDATE", rowCount: 2, replayed: false });
    expect(s.engine.ledger.recorded(clientId, 4)).toMatchObject({ kind: "statement" });
    peer.replies.length = 0;
    peer.deliver(update);
    const replay = summaryOf(await peer.reply(4));
    expect(replay).toMatchObject({ command: "UPDATE", rowCount: 2, replayed: true });
    expect(decodeResult({ columns: [], frames: [], summary: replay }).affectedRows).toBe(2);
    // Ran once: 11 and 12, not 21 and 22.
    await done(peer, 5, "COMMIT");
    peer.deliver(peer.statement(6, "SELECT k FROM m WHERE k > 10"));
    expect(summaryOf(await peer.reply(6)).rowCount).toBe(2);
  } finally {
    await s.close();
    await h.close();
  }
});
