/**
 * engine/transactions.mdx ("Conflicts"; reads through query() do not take turns and never wait
 * behind a callback) and next/README.md ("One writer at a time"): a session's read-only query
 * does not queue behind that session's own autocommit write while the write waits for the writer
 * turn. Outside that case the session's requests keep their order: inside a transaction, behind
 * DDL or transaction control, and for anything that is not a plain read (row locks, volatile
 * functions such as nextval, execute()). The bypassing read runs on the same session and sees
 * every write the session has had acknowledged, none it is still waiting on.
 */
import { afterEach, expect, it, vi } from "vitest";
import { ProtocolClient } from "../owner/client.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { EngineSession } from "../owner/engine.js";
import { Governor } from "../memory/governor.js";
import type { PreparedPlan } from "../exec/executor.js";
import type { PhysicalPlan } from "../ir/ir.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { harness } from "./owner-harness.js";

type Owner = Awaited<ReturnType<typeof publicOwner>>;
const owners: Owner[] = [];
afterEach(async () => {
  vi.restoreAllMocks();
  for (const owner of owners.splice(0)) await owner.close();
});

async function setup(sessions?: Map<EngineSession, string[]>) {
  const owner = await publicOwner({ transactionIdleTimeoutMs: 20_000 });
  owners.push(owner);
  if (sessions !== undefined) {
    const open = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = open(...args);
      const run = session.run.bind(session);
      sessions.set(session, []);
      session.run = (statement, params, context) => {
        sessions.get(session)?.push(statement.text);
        return run(statement, params, context);
      };
      return session;
    });
  }
  const connect = async () => {
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.server.accept(channel.port2);
    await protocol.connect(channel.port1);
    return new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
  };
  const a = await connect(),
    b = await connect();
  await a.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  return { owner, a, b };
}

/** Whether `promise` settles within `ms` (a bound on the bypass, far below any idle timeout). */
const settlesWithin = (promise: Promise<unknown>, ms: number): Promise<boolean> =>
  Promise.race([
    promise.then(
      () => true,
      () => true,
    ),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
  ]);
const ids = async (db: MinnowDatabaseClient, sql = "SELECT id FROM t ORDER BY id") =>
  (await db.query(sql)).rows().map((row) => Number((row as { id: unknown }).id));

it("a read does not wait behind its session's write queued for the turn, and sees what was acknowledged", async () => {
  const { a, b } = await setup();
  await b.execute("INSERT INTO t VALUES (0, 'acknowledged')");
  await a.execute("BEGIN");
  await a.execute("INSERT INTO t VALUES (1, 'staged')");
  const queued = b.execute("INSERT INTO t VALUES (2, 'queued')");
  expect(await settlesWithin(queued, 200)).toBe(false);
  const read = b.query("SELECT id FROM t ORDER BY id");
  expect(await settlesWithin(read, 1000)).toBe(true);
  // B's acknowledged row; not A's staged row, not B's own write still waiting for the turn.
  expect((await read).rows().map((row) => Number((row as { id: unknown }).id))).toEqual([0]);
  expect(await settlesWithin(queued, 50)).toBe(false);
  await a.execute("COMMIT");
  await queued;
  expect(await ids(b)).toEqual([0, 1, 2]);
});

it("a bare BEGIN holds the turn: the queued write waits, the read does not", async () => {
  const { a, b } = await setup();
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (2, 'queued')");
  expect(await settlesWithin(queued, 200)).toBe(false);
  expect(await settlesWithin(b.query("SELECT id FROM t"), 1000)).toBe(true);
  await a.execute("COMMIT");
  await queued;
  expect(await ids(b)).toEqual([2]);
});

it.each([
  ["a row-locking read", (b: MinnowDatabaseClient) => b.query("SELECT id FROM t FOR UPDATE")],
  ["a volatile read (nextval)", (b: MinnowDatabaseClient) => b.query("SELECT nextval('s') AS v")],
  ["a SELECT through execute()", (b: MinnowDatabaseClient) => b.execute("SELECT id FROM t")],
])("%s keeps its place behind the queued write", async (_name, read) => {
  const { a, b } = await setup();
  await a.execute("CREATE SEQUENCE s");
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (2, 'queued')");
  const kept = read(b);
  kept.catch(() => undefined);
  expect(await settlesWithin(kept, 300)).toBe(false);
  await a.execute("COMMIT");
  await queued;
  await kept.catch(() => undefined);
});

it("DDL queued ahead keeps a later read in its place", async () => {
  const { a, b } = await setup();
  await a.execute("BEGIN");
  const ddl = b.execute("CREATE TABLE u(id INTEGER PRIMARY KEY)");
  const read = b.query("SELECT id FROM t");
  expect(await settlesWithin(read, 300)).toBe(false);
  await a.execute("COMMIT");
  await ddl;
  expect((await read).rows()).toEqual([]);
});

it("inside an open transaction the session's reads stay in order and see its staged rows", async () => {
  const { b } = await setup();
  await b.execute("BEGIN");
  const insert = b.execute("INSERT INTO t SELECT g, 'x' FROM generate_series(1, 60000) g");
  const count = b.query("SELECT count(*) AS n FROM t");
  await insert;
  expect(Number(((await count).rows()[0] as { n: unknown }).n)).toBe(60000);
  await b.execute("ROLLBACK");
});

it("writes keep their order: a later write never passes an earlier one", async () => {
  const { a, b } = await setup();
  await a.execute("BEGIN");
  const first = b.execute("INSERT INTO t VALUES (5, 'first')");
  const second = b.execute("INSERT INTO t VALUES (5, 'second')");
  second.catch(() => undefined);
  await a.execute("COMMIT");
  await first;
  await expect(second).rejects.toMatchObject({ sqlState: "23505" });
  expect((await b.query("SELECT v FROM t WHERE id = 5")).rows()).toEqual([{ v: "first" }]);
});

it("cancelling the queued write after a bypassing read cancels only that write", async () => {
  const { a, b } = await setup();
  await a.execute("BEGIN");
  const controller = new AbortController();
  const queued = b.execute("INSERT INTO t VALUES (7, 'cancelled')", [], {
    signal: controller.signal,
  });
  queued.catch(() => undefined);
  expect(await ids(b)).toEqual([]);
  controller.abort(new Error("cancel the queued write"));
  await expect(queued).rejects.toThrow();
  await a.execute("COMMIT");
  await b.execute("INSERT INTO t VALUES (8, 'after')");
  expect(await ids(b)).toEqual([8]);
});

it("closing a connection after a bypassed read still drains its queued write in order", async () => {
  const { a, b } = await setup();
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (9, 'queued')");
  queued.catch(() => undefined);
  expect(await ids(b)).toEqual([]);
  // Close drains the session: the write still waits for the turn, and close waits for it.
  const closed = b.close();
  expect(await settlesWithin(closed, 200)).toBe(false);
  await a.execute("COMMIT");
  expect(await settlesWithin(closed, 2000)).toBe(true);
  await queued;
  expect(await ids(a)).toEqual([9]);
});

it("the bypassing read runs on its own session, and a prepared read bypasses too", async () => {
  const sessions = new Map<EngineSession, string[]>();
  const { a, b } = await setup(sessions);
  const prepared = await b.prepare("SELECT id FROM t ORDER BY id");
  await b.execute("INSERT INTO t VALUES (3, 'b')");
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (4, 'queued')");
  expect(await settlesWithin(queued, 200)).toBe(false);
  const read = prepared.query();
  expect(await settlesWithin(read, 1000)).toBe(true);
  expect((await read).rows()).toEqual([{ id: 3 }]);
  await a.execute("COMMIT");
  await queued;
  // One engine session served B's write, its queued write (which started and waits inside for
  // the turn) and its bypassing read: never a second session with its own state.
  const owner = [...sessions].find(([, texts]) => texts.includes("INSERT INTO t VALUES (3, 'b')"));
  expect(owner?.[1]).toEqual([
    "INSERT INTO t VALUES (3, 'b')",
    "INSERT INTO t VALUES (4, 'queued')",
    "SELECT id FROM t ORDER BY id",
  ]);
});

/**
 * Holds the first read's execution after it ran: `started` resolves when it is held; `release`
 * lets it settle, failing it when asked. Writes (modify plans) are untouched.
 */
function holdFirstRead(owner: Owner, outcome: "fail" | "succeed") {
  let started!: () => void;
  const running = new Promise<void>((resolve) => (started = resolve));
  let release!: () => void;
  const gate = new Promise<void>((resolve) => (release = resolve));
  // The composed engine prepares every plan it runs (owner/compose.ts); not on the owner interface.
  const engine = owner.engine as unknown as { prepare(plan: PhysicalPlan): PreparedPlan };
  const prepare = engine.prepare.bind(engine);
  let held = false;
  vi.spyOn(engine, "prepare").mockImplementation((plan) => {
    const prepared = prepare(plan);
    if (held || plan.root.op === "modify") return prepared;
    held = true;
    return {
      ...prepared,
      execute(options) {
        const execution = prepared.execute(options);
        return {
          ...execution,
          executed: execution.executed.then(async (summary) => {
            started();
            await gate;
            if (outcome === "fail") throw new Error("held read failed");
            return summary;
          }),
        };
      },
    };
  });
  return { running, release };
}

it("a bypassing read that fails late never fails a transaction its session opens afterwards", async () => {
  const { owner, a, b } = await setup();
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (2, 'queued')");
  expect(await settlesWithin(queued, 100)).toBe(false);
  const hold = holdFirstRead(owner, "fail");
  const read = b.query("SELECT id FROM t ORDER BY id");
  read.catch(() => undefined);
  await hold.running;
  await a.execute("COMMIT");
  await queued;
  // Issued after the read: B's BEGIN waits for it, then opens a transaction the read cannot fail.
  const begin = b.execute("BEGIN");
  expect(await settlesWithin(begin, 200)).toBe(false);
  hold.release();
  await expect(read).rejects.toThrow("held read failed");
  await begin;
  try {
    await b.execute("INSERT INTO t VALUES (3, 'later transaction')");
    await b.execute("COMMIT");
  } catch (error) {
    await b.execute("ROLLBACK");
    throw error;
  }
  expect(await ids(b)).toEqual([2, 3]);
});

it("requests issued after a slow bypassing read wait for it, then succeed in order", async () => {
  const { owner, a, b } = await setup();
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (2, 'queued')");
  expect(await settlesWithin(queued, 100)).toBe(false);
  const hold = holdFirstRead(owner, "succeed");
  const read = b.query("SELECT id FROM t ORDER BY id");
  await hold.running;
  await a.execute("COMMIT");
  await queued;
  const begin = b.execute("BEGIN");
  const insert = b.execute("INSERT INTO t VALUES (3, 'later transaction')");
  expect(await settlesWithin(begin, 200)).toBe(false);
  expect(await settlesWithin(insert, 50)).toBe(false);
  hold.release();
  expect((await read).rows()).toEqual([]);
  await begin;
  await insert;
  await b.execute("COMMIT");
  expect(await ids(b)).toEqual([2, 3]);
});

it("a statement that started outside a transaction never fails one opened while it ran (session level)", async () => {
  const { owner } = await setup();
  const session = owner.engine.openSession("attribution", 1, "1");
  const hold = holdFirstRead(owner, "fail");
  const signal = new AbortController().signal;
  const read = session.run(session.plan("SELECT id FROM t ORDER BY id"), [], {
    signal,
    request: null,
    windowBytes: 1 << 20,
    frameRows: null,
  });
  read.done.catch(() => undefined);
  await hold.running;
  await session.begin(false, signal);
  hold.release();
  await expect(read.done).rejects.toThrow("held read failed");
  expect(session.transaction).toBe("open");
  session.rollback();
  session.close();
});

it("concurrent Promise.all db.query() calls on an idle client overlap instead of serializing FIFO", async () => {
  const { owner, b } = await setup();
  await b.execute("INSERT INTO t VALUES (1, 'one'), (2, 'two')");
  const hold = holdFirstRead(owner, "succeed");
  try {
    const read1 = b.query("SELECT id FROM t ORDER BY id");
    await hold.running;
    // Read 1 is still running on an otherwise idle Session 0: Read 2 and Read 3 must run
    // concurrently beside it without waiting for Read 1 to settle.
    const read2 = b.query("SELECT id FROM t WHERE id = 1");
    const read3 = b.query("SELECT count(*) AS n FROM t");
    expect(await settlesWithin(Promise.all([read2, read3]), 1000)).toBe(true);
    expect((await read2).rows()).toEqual([{ id: 1 }]);
    expect(Number(((await read3).rows()[0] as { n: unknown }).n)).toBe(2);
    // A write, DDL, or BEGIN issued after Read 1 must still wait for Read 1 to settle.
    const writeAfter = b.execute("INSERT INTO t VALUES (3, 'three')");
    const ddlAfter = b.execute("CREATE TABLE u(id INTEGER PRIMARY KEY)");
    expect(await settlesWithin(writeAfter, 150)).toBe(false);
    expect(await settlesWithin(ddlAfter, 50)).toBe(false);
    hold.release();
    expect((await read1).rows()).toEqual([{ id: 1 }, { id: 2 }]);
    await writeAfter;
    await ddlAfter;
    // Strict read-your-own-writes after the write is acknowledged.
    expect(await ids(b)).toEqual([1, 2, 3]);
  } finally {
    hold.release();
  }
});

it("preserves the synchronous point-read fast path on an idle session and beside a queued write", async () => {
  const h = harness();
  const a = new MinnowDatabaseClient(await h.connect(), { ready: Promise.resolve() });
  const b = new MinnowDatabaseClient(await h.connect(), { ready: Promise.resolve() });
  await a.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT)");
  await b.execute("INSERT INTO t VALUES (10, 'fast')");
  const before = h.server.stats.synchronous;
  const res = await b.query("SELECT id, v FROM t WHERE id = $1", [10]);
  expect(res.rows()).toEqual([{ id: 10, v: "fast" }]);
  expect(h.server.stats.synchronous).toBe(before + 1);
  // Also stays synchronous when bypassing a write waiting for the writer turn.
  await a.execute("BEGIN");
  const queued = b.execute("INSERT INTO t VALUES (11, 'queued')");
  expect(await settlesWithin(queued, 100)).toBe(false);
  const beforeBypass = h.server.stats.synchronous;
  const bypassed = await b.query("SELECT id, v FROM t WHERE id = $1", [10]);
  expect(bypassed.rows()).toEqual([{ id: 10, v: "fast" }]);
  expect(h.server.stats.synchronous).toBe(beforeBypass + 1);
  await a.execute("COMMIT");
  await queued;
});

it.each(["insert", "upsert", "update", "delete"] as const)(
  "same-client db.query() bypasses an in-flight bulk db.%s() outside a transaction",
  async (op) => {
    const owner = await publicOwner({ transactionIdleTimeoutMs: 20_000 });
    owners.push(owner);
    let started!: () => void;
    const writeRunning = new Promise<void>((resolve) => (started = resolve));
    let finishWrite!: () => void;
    const writeGate = new Promise<void>((resolve) => (finishWrite = resolve));
    const open = owner.engine.openSession.bind(owner.engine);
    vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
      const session = open(...args);
      session.write = (input) => {
        started();
        return {
          results: {
            columns: [],
            poll: () => null,
            next: () => Promise.resolve(null),
            cancel: () => undefined,
          },
          done: writeGate.then(() => ({
            command: input.op.toUpperCase(),
            rowCount: input.rowCount,
            counts: { [input.table]: input.rowCount },
            lsn: null,
          })),
          reachedCommit: false,
          commits: false,
        };
      };
      return session;
    });
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.server.accept(channel.port2);
    await protocol.connect(channel.port1);
    const db = new MinnowDatabaseClient(protocol, { ready: Promise.resolve() });
    await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    await db.execute("INSERT INTO t VALUES (1, 'committed')");
    const bulk = db[op]("t", [{ id: 2, v: "bulk" }]);
    try {
      await writeRunning;
      // The bulk write is in flight on Session 0: a same-client read must bypass it cleanly.
      const read = db.query("SELECT id FROM t ORDER BY id");
      expect(await settlesWithin(read, 1000)).toBe(true);
      expect((await read).rows()).toEqual([{ id: 1 }]);
      expect(await settlesWithin(bulk, 50)).toBe(false);
    } finally {
      finishWrite();
    }
    await bulk;
    // Inside an explicit transaction, a bulk write must NOT be bypassed by a later read.
    await db.execute("BEGIN");
    let txStarted!: () => void;
    const txWriteRunning = new Promise<void>((resolve) => (txStarted = resolve));
    let txFinish!: () => void;
    const txGate = new Promise<void>((resolve) => (txFinish = resolve));
    // Rewire writeGate for the in-transaction call.
    const sessions = (
      owner.engine.openSession as unknown as { mock: { results: Array<{ value: EngineSession }> } }
    ).mock.results;
    const activeSession = sessions[0]?.value;
    if (activeSession === undefined) throw new Error("Missing session");
    activeSession.write = (input) => {
      txStarted();
      return {
        results: {
          columns: [],
          poll: () => null,
          next: () => Promise.resolve(null),
          cancel: () => undefined,
        },
        done: txGate.then(() => ({
          command: input.op.toUpperCase(),
          rowCount: input.rowCount,
          counts: { [input.table]: input.rowCount },
          lsn: null,
        })),
        reachedCommit: false,
        commits: false,
      };
    };
    const txBulk = db[op]("t", [{ id: 3, v: "in-tx" }]);
    await txWriteRunning;
    const txRead = db.query("SELECT id FROM t ORDER BY id");
    expect(await settlesWithin(txRead, 200)).toBe(false);
    txFinish();
    await txBulk;
    await txRead;
    await db.execute("ROLLBACK");
  },
);

it("drains multiple concurrent bypassing reads cleanly when the connection closes", async () => {
  const { owner, b } = await setup();
  await b.execute("INSERT INTO t VALUES (1, 'x')");
  let bSessionClosed = false;
  let readsSettled = 0;
  let closedBeforeBothSettled = false;
  const open = owner.engine.openSession.bind(owner.engine);
  const existingCloseSpies: EngineSession[] = [];
  // Track session.close() on any newly opened session; also check owner.server.sessionCount
  // directly right after quiesce() so dropping the end() bypassing guard fails immediately.
  vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
    const session = open(...args);
    const close = session.close.bind(session);
    session.close = () => {
      bSessionClosed = true;
      if (readsSettled < 2) closedBeforeBothSettled = true;
      close();
    };
    existingCloseSpies.push(session);
    return session;
  });
  // Open a fresh client `c` so our session.close() spy wraps its Session 0 directly.
  const cChannel = new MessageChannel();
  const cProtocol = new ProtocolClient();
  owner.server.accept(cChannel.port2);
  await cProtocol.connect(cChannel.port1);
  const c = new MinnowDatabaseClient(cProtocol, { ready: Promise.resolve() });

  const started: Array<() => void> = [];
  const gates: Array<() => void> = [];
  const engine = owner.engine as unknown as { prepare(plan: PhysicalPlan): PreparedPlan };
  const prepare = engine.prepare.bind(engine);
  let count = 0;
  vi.spyOn(engine, "prepare").mockImplementation((plan) => {
    const prepared = prepare(plan);
    if (plan.root.op === "modify") return prepared;
    return {
      ...prepared,
      execute(options) {
        const index = count++;
        const execution = prepared.execute(options);
        if (index >= 2) return execution;
        let release!: () => void;
        const gate = new Promise<void>((resolve) => (release = resolve));
        gates.push(release);
        return {
          ...execution,
          executed: execution.executed.then(async (summary) => {
            started[index]?.();
            await gate;
            readsSettled++;
            return summary;
          }),
        };
      },
    };
  });
  const reached = [
    new Promise<void>((resolve) => (started[0] = resolve)),
    new Promise<void>((resolve) => (started[1] = resolve)),
  ];
  const r1 = c.query("SELECT id FROM t ORDER BY id");
  const r2 = c.query("SELECT v FROM t ORDER BY id");
  r1.catch(() => undefined);
  r2.catch(() => undefined);
  await Promise.all(reached);
  const stop = owner.server.quiesce("closing");
  try {
    // Neither read has settled yet: Session 0 must stay open immediately after quiesce().
    expect(bSessionClosed).toBe(false);
    expect(closedBeforeBothSettled).toBe(false);
    expect(owner.server.sessionCount).toBeGreaterThan(0);
    // Release only the first bypassing read: the session must stay alive until the second finishes.
    gates[0]?.();
    expect(await settlesWithin(stop.drained, 150)).toBe(false);
    expect(bSessionClosed).toBe(false);
    expect(owner.server.sessionCount).toBeGreaterThan(0);
    gates[1]?.();
    expect(await settlesWithin(stop.drained, 2000)).toBe(true);
    stop.finish();
    expect(closedBeforeBothSettled).toBe(false);
    expect(bSessionClosed).toBe(true);
    expect(owner.server.sessionCount).toBe(0);
  } finally {
    gates[0]?.();
    gates[1]?.();
  }
});

it("drainForReplacement keeps Session 0 open until an idle-slot bypassing read settles", async () => {
  const owner = await publicOwner({ transactionIdleTimeoutMs: 20_000 });
  owners.push(owner);
  const snapshotGovernor = new Governor(64 << 20);
  Object.defineProperty(owner.engine, "snapshots", {
    configurable: true,
    value: {
      governor: snapshotGovernor,
      exportMinimumBytes: 0,
      importGrants: [],
      export: () => Promise.resolve(),
      import: () => Promise.resolve(),
    },
  });
  const connect = async () => {
    const channel = new MessageChannel();
    const protocol = new ProtocolClient();
    owner.server.accept(channel.port2);
    await protocol.connect(channel.port1);
    return { protocol, db: new MinnowDatabaseClient(protocol, { ready: Promise.resolve() }) };
  };
  const restorer = await connect();
  await restorer.db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
  await restorer.db.execute("INSERT INTO t VALUES (1, 'ok')");

  let readerSessionClosed = false;
  let readGateReleased = false;
  let closedWhileReadRunning = false;
  const open = owner.engine.openSession.bind(owner.engine);
  vi.spyOn(owner.engine, "openSession").mockImplementation((...args) => {
    const session = open(...args);
    const close = session.close.bind(session);
    session.close = () => {
      readerSessionClosed = true;
      if (!readGateReleased) closedWhileReadRunning = true;
      close();
    };
    return session;
  });
  const reader = await connect();

  let started!: () => void;
  const readRunning = new Promise<void>((resolve) => (started = resolve));
  let releaseRead!: () => void;
  const readGate = new Promise<void>((resolve) => (releaseRead = resolve));
  const engine = owner.engine as unknown as { prepare(plan: PhysicalPlan): PreparedPlan };
  const prepare = engine.prepare.bind(engine);
  vi.spyOn(engine, "prepare").mockImplementation((plan) => {
    const prepared = prepare(plan);
    if (plan.root.op === "modify") return prepared;
    return {
      ...prepared,
      execute(options) {
        const execution = prepared.execute(options);
        return {
          ...execution,
          executed: execution.executed.then(async (summary) => {
            started();
            await readGate;
            return summary;
          }),
        };
      },
    };
  });

  // Start a bypassing read on reader's idle Session 0 (slot.busy === false, slot.bypassing.size === 1).
  const read = reader.db.query("SELECT id FROM t ORDER BY id");
  let readError: unknown = null;
  let readRows: unknown[] | null = null;
  const readSettled = read.then(
    (res) => {
      readRows = res.rows();
    },
    (err: unknown) => {
      readError = err;
    },
  );
  await readRunning;

  // Trigger drainForReplacement via snapshotImportOpen from the other client while the read is held.
  try {
    const importOpen = restorer.protocol.send({
      t: "admin",
      op: "snapshotImportOpen",
      args: [],
    }).promise;
    // Wait long enough for drainForReplacement to reach the session-close loop.
    expect(await settlesWithin(importOpen, 150)).toBe(false);
    expect(readerSessionClosed).toBe(false);
    expect(closedWhileReadRunning).toBe(false);

    // Release the bypassing read: it settles cleanly, then the session closes and the drain finishes.
    readGateReleased = true;
    releaseRead();
    await readSettled;
    const importResult = await importOpen;
    expect(closedWhileReadRunning).toBe(false);
    expect(readerSessionClosed).toBe(true);
    if (readError !== null) {
      expect((readError as { name?: string }).name).toBe("SessionLostError");
    } else {
      expect(readRows).toEqual([{ id: 1 }]);
    }
    const handleId = importResult.value;
    if (typeof handleId === "string") {
      await restorer.protocol.send({ t: "admin", op: "snapshotImportAbort", args: [handleId] })
        .promise;
    }
  } finally {
    readGateReleased = true;
    releaseRead();
  }
});
