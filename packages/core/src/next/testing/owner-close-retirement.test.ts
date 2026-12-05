/**
 * An owner's close resolves only once every statement it ran has given its resources back and
 * ended its reads. A client query suspended while its scan streams a recent 1 MiB value, when the
 * owner closes (or the client closes first): the connection's drain waited for the run's delivery,
 * not its retirement (`run.cleaned`, `Execution.settled()`), so the close resolved with the scan's
 * grant still holding 25,765,932 B (25,917,768 B in all). A modification's source scan held mid
 * value load: its run had no `cleaned` at all (owner/compose.ts), and a trigger-firing statement's
 * input registered its read on a signal nothing awaited (owner/native-input.ts), so the close
 * resolved while the read still ran. After a write-path failure (the device gone), a strict
 * statement's durability wait rejects: its stream ended without cancelling the rest of the run's
 * result, so the run never retired and the owner's close, which waits for it, never resolved (main
 * closed and left the result's 1,048,576 B charged). When the rest of that result was larger than
 * its window, the stream awaited the run's end before cancelling it, and the run waited for window
 * credit nobody gave: the statement never answered and kept its window until the connection ended.
 * A snapshot import (a close of the old store) was admitted while a statement it cancelled was
 * still reading. An import waiting for such a read, or for another client's commit in flight, when
 * its own connection ended (the owner or the importer's client closed) then waited for that
 * connection's drain, which ends only after the import: the owner's close never resolved, and
 * every other client's request was refused. Law: once close() resolves, owner or client, every
 * grant is closed, the governor holds nothing, and no read a statement started is still running
 * (owner/server.ts `isDrained`); the close resolves; a statement that fails answers with its error
 * and gives its memory back as it ends; an import replaces the store only once no read a statement
 * started on it is running, and an import whose connection ends ends with it (a statement inside a
 * transaction that fails this way aborts the transaction: 25P02, then COMMIT rolls back). Every
 * wait here has a deadline asserted, never the test's timeout.
 */
import { afterAll, beforeEach, expect, it, vi } from "vitest";
import { Governor, type Grant } from "../memory/governor.js";
import { createLowerer } from "../lower/create.js";
import { chunkReads } from "../exec/scan.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerServer } from "../owner/server.js";
import type { OwnerSnapshotOperations } from "../owner/snapshot-connection.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { Harness, autocommit, batch, ints, texts } from "../write/test-support.js";

const held = new Map<Grant, number>();
/** The case each grant was first charged in. */
const chargedIn = new WeakMap<Grant, number>();
let currentCase = 0;
Governor.observeHoldings = (grant, delta) => {
  if (!chargedIn.has(grant)) chargedIn.set(grant, currentCase);
  // A failed case's abandoned close can still release its grants during a later case.
  if (chargedIn.get(grant) !== currentCase) return;
  held.set(grant, (held.get(grant) ?? 0) + delta);
};
// Each case sees only its own grants: one a failed case leaked cannot fail the next, and its
// late releases cannot show in the next case as negative holdings.
beforeEach(() => {
  currentCase++;
  held.clear();
});
afterAll(() => {
  Governor.observeHoldings = null;
});

/** What the statements' grants hold now, by label (empty when they hold nothing). */
function queryHoldings(): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [grant, bytes] of held)
    if (bytes !== 0 && grant.label.startsWith("query#")) out[grant.label] = bytes;
  return out;
}

interface Hold {
  readonly reached: Promise<void>;
  release(): void;
}

function gate(): Hold & { reach(): void; wait: Promise<void> } {
  let reach = (): void => undefined,
    release = (): void => undefined;
  const reached = new Promise<void>((resolve) => {
    reach = resolve;
  });
  const wait = new Promise<void>((resolve) => {
    release = resolve;
  });
  return { reached, release, reach, wait };
}

/** Holds the first streamed value read after its first part until `release`. */
function holdStream(): Hold {
  const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "valueParts")?.value as (
    this: ChunkReader,
    row: number,
  ) => AsyncGenerator<Uint8Array>;
  const hold = gate();
  let held = false;
  vi.spyOn(ChunkReader.prototype, "valueParts").mockImplementation(async function* (
    this: ChunkReader,
    row: number,
  ) {
    for await (const part of original.call(this, row)) {
      yield part;
      if (!held) {
        held = true;
        hold.reach();
        await hold.wait;
      }
    }
  });
  return hold;
}

/** Holds the first value load that suspends, once its values are loaded and charged. */
function holdValueLoad(): Hold {
  const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "loadValues")?.value as (
    this: ChunkReader,
    from: number,
    to: number,
  ) => unknown;
  const hold = gate();
  let hit = false;
  vi.spyOn(ChunkReader.prototype, "loadValues").mockImplementation(function (
    this: ChunkReader,
    from: number,
    to: number,
  ) {
    const result = original.call(this, from, to) as Promise<void> | void;
    if (hit || !(result instanceof Promise)) return result;
    hit = true;
    return result.then(async () => {
      hold.reach();
      await hold.wait;
    });
  });
  return hold;
}

const turns = async (count: number): Promise<void> => {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
};

/** Far above a close (a few ms here, under 100 ms for 3,000 rows), far below the test's timeout:
 * a close that does not resolve fails by assertion. */
const CLOSE_DEADLINE_MS = 5000;

/** Whether `work` settles within `ms`. */
const within = (work: Promise<unknown>, ms: number): Promise<boolean> =>
  Promise.race([
    work.then(
      () => true,
      () => true,
    ),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
  ]);

/** A statement's answer within the deadline: "ok", its error's text, or null for no answer. */
const answer = (work: Promise<unknown>): Promise<string | null> =>
  Promise.race([
    work.then(
      () => "ok",
      (error: unknown) => String(error),
    ),
    new Promise<null>((resolve) => setTimeout(() => resolve(null), CLOSE_DEADLINE_MS)),
  ]);

/** Whether `hold` is reached before `statement` answers (a miss fails at once, by assertion). */
const reachedBefore = (hold: Hold, statement: Promise<unknown>): Promise<boolean> =>
  Promise.race([
    hold.reached.then(() => true),
    statement.then(
      () => false,
      () => false,
    ),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), CLOSE_DEADLINE_MS)),
  ]);

/** Whether the statements' grants are all given back within the deadline. */
async function released(): Promise<boolean> {
  const end = Date.now() + CLOSE_DEADLINE_MS;
  while (Object.keys(queryHoldings()).length !== 0) {
    if (Date.now() > end) return false;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
  return true;
}

/** Asserts that a statement that failed on the failed write path answered with that error. */
async function expectWriteFailure(statement: Promise<unknown>, what: string): Promise<void> {
  const text = await answer(statement);
  expect(text, `${what} answered`).not.toBe(null);
  expect(text).toContain("close and reopen the database");
}

/** A failed statement aborted its read-only transaction (session 1), as any error inside a
 * transaction does in PostgreSQL: the next statement fails with 25P02, and COMMIT rolls back. */
async function expectAborted(client: ProtocolClient): Promise<void> {
  expect(
    await answer(client.query("SELECT 1", [], { session: 1 })),
    "the next statement",
  ).toContain("InFailedTransactionError");
  const commit = client.commit(1);
  expect(await answer(commit), "COMMIT answered").toBe("ok");
  expect((await commit).summary.command, "COMMIT of an aborted transaction").toBe("ROLLBACK");
}

/** The device goes away: every log append fails from now on, so the next commit fails the write
 * path (`WritePathFailedError`) and every later durability wait rejects. */
function loseDevice(): void {
  vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(() =>
    Promise.reject(new Error("the device is gone")),
  );
}

/** Holds the next log append (a commit's durability, past its commit point) until `release`. */
function holdAppend(): Hold {
  const original = Object.getOwnPropertyDescriptor(FileStoreSession.prototype, "appendLog")
    ?.value as (this: FileStoreSession, ...args: unknown[]) => Promise<unknown>;
  const hold = gate();
  let hit = false;
  vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
    this: FileStoreSession,
    ...args: unknown[]
  ) {
    if (!hit) {
      hit = true;
      hold.reach();
      await hold.wait;
    }
    return original.apply(this, args);
  } as never);
  return hold;
}

interface Case {
  /** Unique, and short enough that the test's title shows all of it. */
  readonly name: string;
  /** Who closes: the owner, or the client and then the owner. */
  readonly closing: "owner" | "client then owner";
  /** Statements before the rows are written. */
  readonly setup: readonly string[];
  /** recent: a read-only transaction's snapshot taken before the flush, so the statement reads
   * the value as recent rows through the published group's pages (a streamed read). stored: the
   * value is flushed first; transaction: run in a read-write transaction. */
  readonly mode: "recent" | "stored" | "transaction";
  readonly sql: string;
  /** The write path fails: before the statement runs (it fails on the failed write path), while
   * it is held mid-read (it fails when the read resumes; both before the close), or during the
   * close, while it is held mid-read. */
  readonly failure?: "before" | "mid-read" | "during";
  /** The query's result is about 8 MiB, more than its 2 MiB result window: its producer waits for
   * credit after the failure, so its run ends only once the rest of its result is cancelled. */
  readonly wide?: boolean;
}

const SELECT = "SELECT v FROM t",
  WIDE = "SELECT v FROM t CROSS JOIN generate_series(1, 8) AS g",
  COPY = "INSERT INTO u SELECT k, v FROM t",
  TRIGGER = "CREATE TRIGGER keep AFTER INSERT ON u BEGIN INSERT INTO log VALUES (NEW.k); END";

/** The write-path-failure cases, each with a result within its window and one beyond it. */
const failing = (
  name: string,
  closing: Case["closing"],
  failure: "before" | "mid-read",
): Case[] => [
  { name, closing, setup: [], mode: "recent", sql: SELECT, failure },
  { name: `${name}, wide`, closing, setup: [], mode: "recent", sql: WIDE, failure, wide: true },
];

const cases: readonly Case[] = [
  { name: "query stream", closing: "owner", setup: [], mode: "recent", sql: SELECT },
  { name: "query stream", closing: "client then owner", setup: [], mode: "recent", sql: SELECT },
  { name: "autocommit write's source", closing: "owner", setup: [], mode: "stored", sql: COPY },
  {
    name: "transaction write's source",
    closing: "owner",
    setup: [],
    mode: "transaction",
    sql: COPY,
  },
  {
    // A table with a trigger: the statement runs as a native command (owner/native-input.ts).
    name: "trigger-firing write's source",
    closing: "owner",
    setup: ["CREATE TABLE log (k int)", TRIGGER],
    mode: "stored",
    sql: COPY,
  },
  // A read-only transaction's snapshot predates the failure: its query streams, and its first
  // frame's durability wait rejects.
  ...failing("query failed before", "owner", "before"),
  ...failing("query failed before", "client then owner", "before"),
  // Streaming when the write path fails: its next frame's durability wait rejects.
  ...failing("query failed mid-read", "owner", "mid-read"),
  {
    // Held mid-stream when the owner starts closing; the write path fails before the read ends.
    name: "write path failed during close",
    closing: "owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
    failure: "during",
  },
];

it.each(cases)(
  "$name ($closing closing): the owner's close resolves, holding nothing, once it has ended",
  async (c) => {
    // A background flush publishes only once this gate opens (just before the test's quiesce),
    // so a recent layout's memtables are published after its snapshot, never before it.
    let publish = (): void => undefined;
    const flushes = new Promise<void>((resolve) => {
      publish = resolve;
    });
    const h = new Harness("strict", "memory", 1, undefined, { beforeFlushPublish: () => flushes });
    Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
    await h.open();
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: h.path,
      governor: h.governor,
      spill: new MemorySpillService(),
      reads: chunkReads,
    });
    const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test" });
    const client = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    await client.connect(port2);
    let hold: Hold | null = null,
      close: Promise<void> | null = null;
    try {
      await client.query("CREATE TABLE t (k int, v text)");
      await client.query("CREATE TABLE u (k int, v text)");
      for (const sql of c.setup) await client.query(sql);
      const table = h.path.catalog.tables.find((def) => def.name === "t");
      if (table === undefined) throw new Error("table t missing");
      // Written by the write API: SQL text is capped at 1 MiB. The second row starts the next
      // memtable, so the value's is full and the quiesce below flushes it.
      for (const [k, v] of [
        [1, "x".repeat(1 << 20)],
        [2, "y"],
      ] as const)
        await autocommit(h.path, (statement) =>
          statement.table(table.id).insert(batch(ints([k]), texts([v])), null),
        );
      if (c.mode === "recent") {
        // A read-only transaction keeps its first statement's snapshot.
        await client.begin(1, true);
        await client.query("SELECT k FROM t", [], { session: 1 });
      } else if (c.mode === "transaction") await client.begin(1, false);
      publish();
      await h.path.quiesce();
      if (c.failure === "before") {
        loseDevice();
        await expectWriteFailure(
          client.query("INSERT INTO u VALUES (0, 'z')"),
          "the failed commit",
        );
        await expectWriteFailure(client.query(c.sql, [], { session: 1 }), "the failed query");
        await expectAborted(client);
      } else {
        hold = c.mode === "recent" ? holdStream() : holdValueLoad();
        const query = client.query(c.sql, [], c.mode === "stored" ? {} : { session: 1 });
        query.catch(() => undefined);
        expect(
          await reachedBefore(hold, query),
          "the hold was reached before the query ended",
        ).toBe(true);
        if (c.failure === "mid-read") {
          loseDevice();
          await expectWriteFailure(
            client.query("INSERT INTO u VALUES (0, 'z')"),
            "the failed commit",
          );
          hold.release();
          hold = null;
          await expectWriteFailure(query, "the failed query");
          await expectAborted(client);
        }
      }
      // A failed statement gives its memory back as its run ends, not when its connection does.
      if (c.failure === "before" || c.failure === "mid-read")
        expect(await released(), "the failed query's memory given back").toBe(true);
      let usedAtClose: number | null = null;
      close = (async () => {
        if (c.closing === "client then owner") client.close();
        const stop = server.quiesce("closing");
        await stop.drained;
        stop.finish();
        port1.close();
        port2.close();
        await engine.close();
        await h.close();
        usedAtClose = h.governor.usedBytes;
      })();
      void close.catch(() => undefined);
      if (hold !== null) {
        await turns(32);
        expect(usedAtClose, "closed while a statement's read was still in flight").toBe(null);
        if (c.failure === "during") {
          loseDevice();
          await expectWriteFailure(
            autocommit(h.path, (statement) =>
              statement.table(table.id).insert(batch(ints([3]), texts(["z"])), null),
            ),
            "the failed commit",
          );
        }
        hold.release();
      }
      expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
      expect(usedAtClose, "held once the owner closed").toBe(0);
    } finally {
      hold?.release();
      vi.restoreAllMocks();
      // Bounded: a close that hangs here would report the test's timeout, not the failure.
      if (close === null)
        await within(
          (async () => {
            client.close();
            await engine.close();
            await h.close();
          })(),
          CLOSE_DEADLINE_MS,
        );
      else await within(close, 0);
    }
  },
);

// A snapshot import replaces the store: a close of the old one. It cancels every statement on the
// connections it keeps open, its own included, and must not be admitted while a cancelled
// statement still reads or a commit is still in flight. If its own connection ends while it waits
// (the owner closes, or the importer's client does), the import ends with it: its connection is
// drained only once the import request has ended, so the import must not wait for that drain.
interface ImportCase {
  /** What the import waits for, and on whose connection. */
  readonly name: string;
  /** A statement's cancelled read, held mid-stream, or another client's commit, held in its log
   * append. */
  readonly waits: "read" | "commit";
  readonly reader: "reader" | "importer";
  /** Who closes while the import waits: nobody (the import then opens and is aborted). */
  readonly closer: "nobody" | "owner" | "importer's client";
}

const importCases: readonly ImportCase[] = [
  { name: "another connection's read", waits: "read", reader: "reader", closer: "nobody" },
  { name: "the importer's own read", waits: "read", reader: "importer", closer: "nobody" },
  { name: "another connection's read", waits: "read", reader: "reader", closer: "owner" },
  {
    name: "another connection's read",
    waits: "read",
    reader: "reader",
    closer: "importer's client",
  },
  { name: "the importer's own read", waits: "read", reader: "importer", closer: "owner" },
  { name: "a commit in flight", waits: "commit", reader: "reader", closer: "owner" },
];

/** Whether a new client's `SELECT 1` is answered within the deadline: "ok", or the last answer
 * (null for none). A client that connects while a replacement is still ending is ended with the
 * replacement's connections, so each attempt is a new client. */
async function served(server: OwnerServer): Promise<string | null> {
  const end = Date.now() + CLOSE_DEADLINE_MS;
  for (;;) {
    const client = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    server.accept(port1);
    let last = await answer(client.connect(port2));
    if (last === "ok") last = await answer(client.query("SELECT 1"));
    client.close();
    port1.close();
    port2.close();
    if (last === "ok" || Date.now() >= end) return last;
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

it.each(importCases)(
  "an import waiting for $name ($closer closing) is never admitted while it runs; the owner's close resolves",
  async (c) => {
    let publish = (): void => undefined;
    const flushes = new Promise<void>((resolve) => {
      publish = resolve;
    });
    const h = new Harness("strict", "memory", 1, undefined, { beforeFlushPublish: () => flushes });
    Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
    await h.open();
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: h.path,
      governor: h.governor,
      spill: new MemorySpillService(),
      reads: chunkReads,
    });
    let waiting = false;
    const imports: Array<{ waiting: boolean; holdings: Record<string, number> }> = [];
    // Stands in for the native import: records when the store would be replaced.
    const snapshots: OwnerSnapshotOperations = {
      governor: h.governor,
      exportMinimumBytes: 0,
      export: () => Promise.reject(new Error("no export here")),
      importGrants: [],
      async import(source) {
        imports.push({ waiting, holdings: queryHoldings() });
        for await (const chunk of source) void chunk;
      },
    };
    const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
    const reader = new ProtocolClient(),
      importer = new ProtocolClient();
    const a = new MessageChannel(),
      b = new MessageChannel();
    server.accept(a.port1);
    server.accept(b.port1);
    await reader.connect(a.port2);
    await importer.connect(b.port2);
    const holder = c.reader === "importer" ? importer : reader;
    let hold: Hold | null = null,
      close: Promise<void> | null = null,
      usedAtClose: number | null = null;
    const closeOwner = (): Promise<void> => {
      const closing = (async () => {
        reader.close();
        importer.close();
        const stop = server.quiesce("closing");
        await stop.drained;
        stop.finish();
        for (const port of [a.port1, a.port2, b.port1, b.port2]) port.close();
        await engine.close();
        await h.close();
        usedAtClose = h.governor.usedBytes;
      })();
      void closing.catch(() => undefined);
      return closing;
    };
    try {
      await reader.query("CREATE TABLE t (k int, v text)");
      const table = h.path.catalog.tables.find((def) => def.name === "t");
      if (table === undefined) throw new Error("table t missing");
      for (const [k, v] of [
        [1, "x".repeat(1 << 20)],
        [2, "y"],
      ] as const)
        await autocommit(h.path, (statement) =>
          statement.table(table.id).insert(batch(ints([k]), texts([v])), null),
        );
      if (c.waits === "read") {
        await holder.begin(1, true);
        await holder.query("SELECT k FROM t", [], { session: 1 });
      }
      publish();
      await h.path.quiesce();
      let statement: Promise<unknown>;
      if (c.waits === "read") {
        hold = holdStream();
        statement = holder.query(SELECT, [], { session: 1 });
      } else {
        hold = holdAppend();
        statement = reader.query("INSERT INTO t VALUES (3, 'z')");
      }
      statement.catch(() => undefined);
      expect(
        await reachedBefore(hold, statement),
        "the hold was reached before the statement ended",
      ).toBe(true);
      waiting = true;
      const open = importer.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
      open.catch(() => undefined);
      await turns(64);
      expect(imports, "imports admitted while what the import waits for runs").toEqual([]);
      if (c.closer === "owner") close = closeOwner();
      else if (c.closer === "importer's client") importer.close();
      await turns(32);
      expect(usedAtClose, "closed while the import still waited").toBe(null);
      waiting = false;
      hold.release();
      hold = null;
      if (c.closer === "nobody") {
        expect(await within(open, CLOSE_DEADLINE_MS), "the import opened").toBe(true);
        const { value: id } = await open;
        if (typeof id !== "string") throw new TypeError("An import handle is a string");
        expect(imports).toEqual([{ waiting: false, holdings: {} }]);
        const abort = importer.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise;
        expect(await within(abort, CLOSE_DEADLINE_MS), "the import aborted").toBe(true);
      } else if (c.closer === "importer's client")
        // The import ended with its connection: the database serves everyone else again.
        expect(await served(server), "a new client's query").toBe("ok");
      close ??= closeOwner();
      expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
      expect(usedAtClose, "held once the owner closed").toBe(0);
      if (c.closer !== "nobody")
        expect(imports, "imports admitted after the importer's connection ended").toEqual([]);
    } finally {
      hold?.release();
      vi.restoreAllMocks();
      // Bounded: a close that hangs here would report the test's timeout, not the failure.
      await within(close ?? closeOwner(), close === null ? CLOSE_DEADLINE_MS : 0);
    }
  },
);

// An import whose connection ends while it waits ends with it. When that connection's earlier
// export left it a snapshot transport, the transport's close releases the reservation at once,
// and another client's import can be admitted: it waits for the first import's request, so the
// first must not then wait for the second.
it("an import whose connection ended does not wait for a later import admitted meanwhile", async () => {
  let publish = (): void => undefined;
  const flushes = new Promise<void>((resolve) => {
    publish = resolve;
  });
  const h = new Harness("strict", "memory", 1, undefined, { beforeFlushPublish: () => flushes });
  Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  let waiting = false;
  const imports: Array<{ waiting: boolean; holdings: Record<string, number> }> = [];
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    async export(sink) {
      await sink.write(new Uint8Array(16));
    },
    importGrants: [],
    async import(source) {
      imports.push({ waiting, holdings: queryHoldings() });
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const reader = new ProtocolClient(),
    importer = new ProtocolClient(),
    second = new ProtocolClient();
  const a = new MessageChannel(),
    b = new MessageChannel(),
    c = new MessageChannel();
  server.accept(a.port1);
  server.accept(b.port1);
  await reader.connect(a.port2);
  await importer.connect(b.port2);
  const admin = (
    client: ProtocolClient,
    op:
      | "snapshotExportOpen"
      | "snapshotExportRead"
      | "snapshotExportClose"
      | "snapshotImportOpen"
      | "snapshotImportAbort",
    args: string[] = [],
  ) => {
    const sent = client.send({ t: "admin", op, args }).promise;
    sent.catch(() => undefined);
    return sent;
  };
  let hold: Hold | null = null,
    usedAtClose: number | null = null;
  let startClose = (): void => undefined;
  const closing = new Promise<void>((resolve) => {
    startClose = resolve;
  });
  const close = (async () => {
    await closing;
    for (const client of [reader, importer, second]) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of [a.port1, a.port2, b.port1, b.port2, c.port1, c.port2]) port.close();
    await engine.close();
    await h.close();
    usedAtClose = h.governor.usedBytes;
  })();
  void close.catch(() => undefined);
  try {
    await reader.query("CREATE TABLE t (k int, v text)");
    const table = h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    for (const [k, v] of [
      [1, "x".repeat(1 << 20)],
      [2, "y"],
    ] as const)
      await autocommit(h.path, (statement) =>
        statement.table(table.id).insert(batch(ints([k]), texts([v])), null),
      );
    await reader.begin(1, true);
    await reader.query("SELECT k FROM t", [], { session: 1 });
    publish();
    await h.path.quiesce();
    // The importer exports first (as exportSnapshot does), on the connection it then imports on.
    const { value: exported } = await admin(importer, "snapshotExportOpen");
    if (typeof exported !== "string") throw new TypeError("An export handle is a string");
    while ((await admin(importer, "snapshotExportRead", [exported])).value !== null);
    await admin(importer, "snapshotExportClose", [exported]);
    hold = holdStream();
    const query = reader.query(SELECT, [], { session: 1 });
    query.catch(() => undefined);
    expect(await reachedBefore(hold, query), "the hold was reached before the query ended").toBe(
      true,
    );
    waiting = true;
    void admin(importer, "snapshotImportOpen");
    await turns(64);
    importer.close();
    await turns(32);
    server.accept(c.port1);
    expect(await answer(second.connect(c.port2)), "the second client connected").toBe("ok");
    const open = admin(second, "snapshotImportOpen");
    await turns(64);
    expect(imports, "imports admitted while the cancelled query reads").toEqual([]);
    waiting = false;
    hold.release();
    hold = null;
    expect(await within(open, CLOSE_DEADLINE_MS), "the second import opened").toBe(true);
    const { value: id } = await open;
    if (typeof id !== "string") throw new TypeError("An import handle is a string");
    expect(imports).toEqual([{ waiting: false, holdings: {} }]);
    const abort = admin(second, "snapshotImportAbort", [id]);
    expect(await within(abort, CLOSE_DEADLINE_MS), "the second import aborted").toBe(true);
    startClose();
    expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
  } finally {
    hold?.release();
    vi.restoreAllMocks();
    startClose();
    await within(close, CLOSE_DEADLINE_MS);
  }
});

// The ended import's request outlived its connection: it waited for a disconnected reader's
// cleanup, and woke after its reservation was released and a new client subscribed. It must not
// retire that client's live feed (`OwnerServer.reserveReplacement`: retirement belongs to the
// import that holds the reservation).
it("an import whose connection ended retires no later client's live subscription", async () => {
  let publish = (): void => undefined;
  const flushes = new Promise<void>((resolve) => {
    publish = resolve;
  });
  const h = new Harness("strict", "memory", 1, undefined, { beforeFlushPublish: () => flushes });
  Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  let waiting = false;
  const imports: Array<{ waiting: boolean; holdings: Record<string, number> }> = [];
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    async export(sink) {
      await sink.write(new Uint8Array(16));
    },
    importGrants: [],
    async import(source) {
      imports.push({ waiting, holdings: queryHoldings() });
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const reader = new ProtocolClient(),
    importer = new ProtocolClient(),
    second = new ProtocolClient();
  const a = new MessageChannel(),
    b = new MessageChannel(),
    c = new MessageChannel();
  server.accept(a.port1);
  server.accept(b.port1);
  await reader.connect(a.port2);
  await importer.connect(b.port2);
  const admin = (
    client: ProtocolClient,
    op:
      | "snapshotExportOpen"
      | "snapshotExportRead"
      | "snapshotExportClose"
      | "snapshotImportOpen"
      | "snapshotImportAbort",
    args: string[] = [],
  ) => {
    const sent = client.send({ t: "admin", op, args }).promise;
    sent.catch(() => undefined);
    return sent;
  };
  let hold: Hold | null = null,
    usedAtClose: number | null = null;
  let startClose = (): void => undefined;
  const closing = new Promise<void>((resolve) => {
    startClose = resolve;
  });
  const close = (async () => {
    await closing;
    for (const client of [reader, importer, second]) client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    for (const port of [a.port1, a.port2, b.port1, b.port2, c.port1, c.port2]) port.close();
    await engine.close();
    await h.close();
    usedAtClose = h.governor.usedBytes;
  })();
  void close.catch(() => undefined);
  try {
    await reader.query("CREATE TABLE t (k int, v text)");
    const table = h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    for (const [k, v] of [
      [1, "x".repeat(1 << 20)],
      [2, "y"],
    ] as const)
      await autocommit(h.path, (statement) =>
        statement.table(table.id).insert(batch(ints([k]), texts([v])), null),
      );
    await reader.begin(1, true);
    await reader.query("SELECT k FROM t", [], { session: 1 });
    publish();
    await h.path.quiesce();
    // The importer exports first (as exportSnapshot does), on the connection it then imports on.
    const { value: exported } = await admin(importer, "snapshotExportOpen");
    if (typeof exported !== "string") throw new TypeError("An export handle is a string");
    while ((await admin(importer, "snapshotExportRead", [exported])).value !== null);
    await admin(importer, "snapshotExportClose", [exported]);
    hold = holdStream();
    const query = reader.query(SELECT, [], { session: 1 });
    query.catch(() => undefined);
    expect(await reachedBefore(hold, query), "the hold was reached before the query ended").toBe(
      true,
    );
    // The old query's request has ended; only its disconnected reader's cleanup remains.
    reader.close();
    await turns(64);
    expect(server.inFlight.size).toBe(0);
    waiting = true;
    void admin(importer, "snapshotImportOpen");
    await turns(64);
    expect(server.inFlight.size, "the import waits for the dropped reader's cleanup").toBe(1);
    importer.close();
    await turns(32);
    server.accept(c.port1);
    expect(await answer(second.connect(c.port2)), "the second client connected").toBe("ok");
    const deliveries: number[] = [];
    const sub = second.subscribeLive("SELECT count(*) FROM t", [], {
      onResult(result) {
        deliveries.push(Number(result.rows()[0]?.[0]));
      },
      onError(error) {
        throw error;
      },
    });
    for (let i = 0; i < 1024 && deliveries.length === 0; i++) await turns(1);
    expect(deliveries, "the new client's first live result").toEqual([2]);
    waiting = false;
    hold.release();
    hold = null;
    // The old import wakes now, with its connection ended.
    for (let i = 0; i < 1024 && server.inFlight.size !== 0; i++) await turns(1);
    expect(server.inFlight.size, "the ended import's request settled").toBe(0);
    expect(imports, "no import was admitted").toEqual([]);
    await second.query("INSERT INTO t VALUES (3, 'z')");
    expect(Number((await second.query("SELECT count(*) FROM t")).rows()[0]?.[0])).toBe(3);
    for (let i = 0; i < 1024 && deliveries.length < 2; i++) await turns(1);
    sub.close();
    expect(deliveries, "the new client's live subscription survives the ended import").toEqual([
      2, 3,
    ]);
    startClose();
    expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
  } finally {
    hold?.release();
    vi.restoreAllMocks();
    startClose();
    await within(close, CLOSE_DEADLINE_MS);
  }
});

// The same law while the import retires the live runtime: that waits for a live re-execution's
// read in flight, and the importer's connection can end meanwhile, releasing the reservation. A
// later client's subscription must start on a runtime of its own, not on the one being closed.
it("an import whose connection ended while it retired live queries fails no later subscription", async () => {
  const h = new Harness("strict", "memory", 1);
  Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const imports: Array<Record<string, number>> = [];
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    async export(sink) {
      await sink.write(new Uint8Array(16));
    },
    importGrants: [],
    async import(source) {
      imports.push(queryHoldings());
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const watcher = new ProtocolClient(),
    importer = new ProtocolClient(),
    second = new ProtocolClient();
  const a = new MessageChannel(),
    b = new MessageChannel(),
    c = new MessageChannel();
  server.accept(a.port1);
  server.accept(b.port1);
  await watcher.connect(a.port2);
  await importer.connect(b.port2);
  const admin = (
    op: "snapshotExportOpen" | "snapshotExportRead" | "snapshotExportClose" | "snapshotImportOpen",
    args: string[] = [],
  ) => {
    const sent = importer.send({ t: "admin", op, args }).promise;
    sent.catch(() => undefined);
    return sent;
  };
  let hold: Hold | null = null,
    usedAtClose: number | null = null,
    closing: Promise<void> | null = null;
  const close = () =>
    (closing ??= (async () => {
      for (const client of [watcher, importer, second]) client.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const port of [a.port1, a.port2, b.port1, b.port2, c.port1, c.port2]) port.close();
      await engine.close();
      await h.close();
      usedAtClose = h.governor.usedBytes;
    })());
  try {
    await watcher.query("CREATE TABLE t (k int, v text)");
    const table = h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    for (const [k, v] of [
      [1, "x".repeat(1 << 20)],
      [2, "y"],
    ] as const)
      await autocommit(h.path, (statement) =>
        statement.table(table.id).insert(batch(ints([k]), texts([v])), null),
      );
    await h.path.quiesce();
    // The importer exports first, so its connection's end closes a snapshot transport, which
    // releases the reservation.
    const { value: exported } = await admin("snapshotExportOpen");
    if (typeof exported !== "string") throw new TypeError("An export handle is a string");
    while ((await admin("snapshotExportRead", [exported])).value !== null);
    await admin("snapshotExportClose", [exported]);
    hold = holdValueLoad();
    const watched: string[] = [];
    watcher.subscribeLive("SELECT v FROM t", [], {
      onResult(result) {
        watched.push(String(result.rows().length));
      },
      onError(error) {
        watched.push(String(error));
      },
    });
    expect(await reachedBefore(hold, new Promise(() => undefined)), "the live read is held").toBe(
      true,
    );
    void admin("snapshotImportOpen");
    await turns(64);
    expect(server.inFlight.size, "the import waits for the held live read").toBe(1);
    importer.close();
    await turns(32);
    server.accept(c.port1);
    expect(await answer(second.connect(c.port2)), "the second client connected").toBe("ok");
    const deliveries: string[] = [];
    const sub = second.subscribeLive("SELECT count(*) FROM t", [], {
      onResult(result) {
        deliveries.push(String(result.rows()[0]?.[0]));
      },
      onError(error) {
        deliveries.push(String(error));
      },
    });
    for (let i = 0; i < 1024 && deliveries.length === 0; i++) await turns(1);
    expect(deliveries, "the new client's first live result").toEqual(["2"]);
    hold.release();
    hold = null;
    for (let i = 0; i < 1024 && server.inFlight.size !== 0; i++) await turns(1);
    expect(server.inFlight.size, "the ended import's request settled").toBe(0);
    expect(imports, "no import was admitted").toEqual([]);
    expect(await answer(second.query("INSERT INTO t VALUES (3, 'z')"))).toBe("ok");
    for (let i = 0; i < 1024 && deliveries.length < 2; i++) await turns(1);
    sub.close();
    expect(deliveries, "the new client's live subscription keeps publishing").toEqual(["2", "3"]);
    expect(await within(close(), CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
  } finally {
    hold?.release();
    vi.restoreAllMocks();
    await within(close(), CLOSE_DEADLINE_MS);
  }
});

// A failed result aborts its transaction also when its run had already finished: a query that
// read its rows from the memtable, synchronously, before its first frame's durability wait.
it("a query that finished before its result failed aborts its transaction", async () => {
  const h = new Harness("strict", "memory");
  Object.defineProperty(h, "governor", { value: new Governor(64 * 1024 * 1024) });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test" });
  const client = new ProtocolClient();
  const { port1, port2 } = new MessageChannel();
  server.accept(port1);
  await client.connect(port2);
  try {
    await client.query("CREATE TABLE t (k int, v text)");
    await client.query("INSERT INTO t VALUES (1, 'a'), (2, 'b')");
    await client.begin(1, true);
    await client.query("SELECT k FROM t", [], { session: 1 });
    loseDevice();
    await expectWriteFailure(client.query("INSERT INTO t VALUES (3, 'c')"), "the failed commit");
    await expectWriteFailure(client.query("SELECT k, v FROM t", [], { session: 1 }), "the query");
    await expectAborted(client);
  } finally {
    vi.restoreAllMocks();
    await within(
      (async () => {
        client.close();
        const stop = server.quiesce("closing");
        await stop.drained;
        stop.finish();
        port1.close();
        port2.close();
        await engine.close();
        await h.close();
      })(),
      CLOSE_DEADLINE_MS,
    );
  }
});

// A replacement that ends (here an import aborted, so nothing was replaced) ends the connections
// it kept open. A connection the owner accepted whose hello it has not read yet belongs to no
// database incarnation: its hello is answered afterwards, with the database's identity.
it("an import that ends leaves a connection still waiting for its hello to be greeted", async () => {
  const h = new Harness("strict", "memory");
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    export: () => Promise.reject(new Error("no export here")),
    importGrants: [],
    async import(source) {
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const importer = new ProtocolClient(),
    late = new ProtocolClient();
  const a = new MessageChannel(),
    b = new MessageChannel();
  server.accept(a.port1);
  await importer.connect(a.port2);
  try {
    const open = importer.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
    expect(await within(open, CLOSE_DEADLINE_MS), "the import opened").toBe(true);
    const { value: id } = await open;
    if (typeof id !== "string") throw new TypeError("An import handle is a string");
    // Accepted; its hello not read yet when the import ends.
    server.accept(b.port1);
    const abort = importer.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise;
    expect(await within(abort, CLOSE_DEADLINE_MS), "the import aborted").toBe(true);
    expect(await answer(late.connect(b.port2)), "the late client connected").toBe("ok");
    expect(await answer(late.query("SELECT 1")), "the late client's query").toBe("ok");
  } finally {
    await within(
      (async () => {
        importer.close();
        late.close();
        const stop = server.quiesce("closing");
        await stop.drained;
        stop.finish();
        for (const port of [a.port1, a.port2, b.port1, b.port2]) port.close();
        await engine.close();
        await h.close();
      })(),
      CLOSE_DEADLINE_MS,
    );
  }
});

// The same, with the connection accepted before the import opened: the import's reservation
// drained every connection it found, this one too, though it had run nothing. Left open and
// greeted, it answered every result with SessionLostError ("nothing took effect"), an
// INSERT … RETURNING that committed included.
it("a connection accepted before an import that ends serves once greeted", async () => {
  const h = new Harness("strict", "memory");
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    export: () => Promise.reject(new Error("no export here")),
    importGrants: [],
    async import(source) {
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const importer = new ProtocolClient(),
    late = new ProtocolClient();
  const a = new MessageChannel(),
    b = new MessageChannel();
  server.accept(a.port1);
  await importer.connect(a.port2);
  try {
    await importer.query("CREATE TABLE t (k int)");
    // Accepted; its hello not read yet when the import opens and ends.
    server.accept(b.port1);
    const open = importer.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
    expect(await within(open, CLOSE_DEADLINE_MS), "the import opened").toBe(true);
    const { value: id } = await open;
    if (typeof id !== "string") throw new TypeError("An import handle is a string");
    const abort = importer.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise;
    expect(await within(abort, CLOSE_DEADLINE_MS), "the import aborted").toBe(true);
    expect(await answer(late.connect(b.port2)), "the late client connected").toBe("ok");
    expect(await answer(late.query("SELECT 1")), "the late client's query").toBe("ok");
    const inserted = late.query("INSERT INTO t VALUES (7) RETURNING k");
    expect(await answer(inserted), "the late client's INSERT … RETURNING").toBe("ok");
    expect((await inserted).rows(), "its RETURNING rows").toEqual([[7]]);
    // Its prepared statements too: a drain closes a connection's prepared cache, so one drained
    // and then let go answers "Prepared statement 1 does not exist" (#93 round 7 review, UDF).
    const prepared = late.prepare("SELECT k FROM t WHERE k = $1");
    expect(await answer(prepared), "the late client's prepare").toBe("ok");
    const executed = late.execute((await prepared).id, [7]);
    expect(await answer(executed), "the late client's execute").toBe("ok");
    expect((await executed).rows(), "its prepared rows").toEqual([[7]]);
  } finally {
    await within(
      (async () => {
        importer.close();
        late.close();
        const stop = server.quiesce("closing");
        await stop.drained;
        stop.finish();
        for (const port of [a.port1, a.port2, b.port1, b.port2]) port.close();
        await engine.close();
        await h.close();
      })(),
      CLOSE_DEADLINE_MS,
    );
  }
});

// The same cycle from the import's next step: A waits for a commit of a client that has left
// (its dropped connection is not drained by the replacement drain), A's connection ends, import B
// starts and waits for A, B's connection ends too, then the commit lands. A must not go on to wait
// for B's dropped connection, which is drained only once B's request, waiting for A, has ended.
it("an import whose connection ended does not wait for a later import's dropped connection", async () => {
  const h = new Harness("strict", "memory");
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
  });
  let admitted = 0;
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    async export(sink) {
      await sink.write(new Uint8Array(16));
    },
    importGrants: [],
    async import(source) {
      admitted++;
      for await (const chunk of source) void chunk;
    },
  };
  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const ports: MessagePort[] = [];
  const connected = async (): Promise<ProtocolClient> => {
    const client = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    ports.push(port1, port2);
    server.accept(port1);
    await client.connect(port2);
    return client;
  };
  const admin = (
    client: ProtocolClient,
    op: "snapshotExportOpen" | "snapshotExportRead" | "snapshotExportClose" | "snapshotImportOpen",
    args: string[] = [],
  ) => {
    const sent = client.send({ t: "admin", op, args }).promise;
    sent.catch(() => undefined);
    return sent;
  };
  const writer = await connected(),
    a = await connected();
  let hold: Hold | null = null,
    close: Promise<void> | null = null,
    usedAtClose: number | null = null;
  const closeOwner = (): Promise<void> => {
    const closing = (async () => {
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const port of ports) port.close();
      await engine.close();
      await h.close();
      usedAtClose = h.governor.usedBytes;
    })();
    void closing.catch(() => undefined);
    return closing;
  };
  try {
    await writer.query("CREATE TABLE t (k int, v text)");
    const { value: exported } = await admin(a, "snapshotExportOpen");
    if (typeof exported !== "string") throw new TypeError("An export handle is a string");
    while ((await admin(a, "snapshotExportRead", [exported])).value !== null);
    await admin(a, "snapshotExportClose", [exported]);
    hold = holdAppend();
    const insert = writer.query("INSERT INTO t VALUES (1, 'a')");
    insert.catch(() => undefined);
    expect(await reachedBefore(hold, insert), "the commit was held past its commit point").toBe(
      true,
    );
    writer.close();
    await turns(32);
    void admin(a, "snapshotImportOpen");
    await turns(64);
    a.close();
    await turns(32);
    const b = await connected();
    void admin(b, "snapshotImportOpen");
    await turns(64);
    b.close();
    await turns(32);
    hold.release();
    hold = null;
    expect(await served(server), "a new client's query").toBe("ok");
    expect(admitted, "imports admitted").toBe(0);
    close = closeOwner();
    expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
  } finally {
    hold?.release();
    vi.restoreAllMocks();
    // Bounded: a close that hangs here would report the test's timeout, not the failure.
    await within(close ?? closeOwner(), close === null ? CLOSE_DEADLINE_MS : 0);
  }
});

// A connection accepted but not greeted when the owner closes: the close ends it before its hello
// is read, and the owner's only answer is `stepDown`. The client's handshake must settle with that
// refusal (as a hello read while stepping down is answered), not wait for a welcome that never
// comes. Its reason is the one a hello read then gets: a superseded owner's sends the client to
// `superseded` (the connector stops), any other step-down to `steppingDown` (it tries again).
it.each([
  ["closing", "steppingDown"],
  ["lockLost", "steppingDown"],
  ["superseded", "superseded"],
] as const)(
  "a connection the owner's close (%s) ended before its hello was read refuses its handshake (%s)",
  async (stepDown, refused) => {
    const h = new Harness("strict", "memory");
    await h.open();
    const engine = composeEngine({
      planner: createLowerer(),
      writePath: h.path,
      governor: h.governor,
      spill: new MemorySpillService(),
      reads: chunkReads,
    });
    const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test" });
    const late = new ProtocolClient();
    const { port1, port2 } = new MessageChannel();
    try {
      server.accept(port1);
      const stop = server.quiesce(stepDown);
      expect(await within(stop.drained, CLOSE_DEADLINE_MS), "the close drained").toBe(true);
      stop.finish();
      const connected = late.connect(port2);
      connected.catch(() => undefined);
      expect(
        await within(connected, CLOSE_DEADLINE_MS),
        "the late client's handshake answered",
      ).toBe(true);
      await expect(connected).rejects.toMatchObject({
        code: "MINNOW_CONNECTION_REFUSED",
        reason: refused,
      });
    } finally {
      late.close();
      port1.close();
      port2.close();
      await within(
        (async () => {
          await engine.close();
          await h.close();
        })(),
        CLOSE_DEADLINE_MS,
      );
    }
  },
);

// A client's autocommit INSERT is past its commit point (its log append held) when its connection
// is dropped; it reconnects and resends the INSERT while an import is reserving or admitted (#93
// round 7 review, P1). The INSERT commits on its old connection. Main answered the resend
// "Database replacement is in progress" (`SnapshotHandleError`, nothing took effect): a caller
// that retried it inserted the row twice. Law: an answer to a write that committed never says
// nothing took effect; it says it committed (ok, `CommittedWithoutResultError`) or that its effect
// is unknown. other: another client imports while the write is held, then the writer reconnects;
// self: the writer reconnects, then imports; late: the import is admitted before the reconnect;
// control: no import.
for (const shape of ["other", "self", "late", "control"] as const)
  for (const returning of [false, true])
    it(`a committed write resent during an import is not answered as refused (${shape}${returning ? ", RETURNING" : ""})`, async () => {
      const h = new Harness("strict", "memory");
      await h.open();
      const engine = composeEngine({
        planner: createLowerer(),
        writePath: h.path,
        governor: h.governor,
        spill: new MemorySpillService(),
        reads: chunkReads,
      });
      let admitted = 0;
      const snapshots: OwnerSnapshotOperations = {
        governor: h.governor,
        exportMinimumBytes: 0,
        export: () => Promise.reject(new Error("no export here")),
        importGrants: [],
        async import(source) {
          admitted++;
          for await (const chunk of source) void chunk;
        },
      };
      const server = new OwnerServer(engine, {
        ownerId: "test",
        epoch: 1,
        build: "test",
        snapshots,
      });
      const ports: MessagePort[] = [];
      const port = (): MessagePort => {
        const { port1, port2 } = new MessageChannel();
        ports.push(port1, port2);
        server.accept(port1);
        return port2;
      };
      const writer = new ProtocolClient(),
        other = new ProtocolClient(),
        reader = new ProtocolClient();
      let hold: Hold | null = null;
      try {
        await writer.connect(port());
        await other.connect(port());
        await writer.query("CREATE TABLE m (k int)");
        hold = holdAppend();
        const write = writer.query(`INSERT INTO m VALUES (10)${returning ? " RETURNING k" : ""}`);
        write.catch(() => undefined);
        expect(await reachedBefore(hold, write), "the INSERT reached its log append").toBe(true);
        let importer: ProtocolClient | null = null;
        let open: Promise<{ value?: unknown }> | null = null;
        if (shape === "other" || shape === "late") {
          importer = other;
          open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
          await turns(16);
        }
        if (shape === "late") {
          hold.release();
          for (let i = 0; i < 200 && admitted === 0; i++) await turns(1);
          expect(admitted, "the import was admitted before the reconnect").toBe(1);
        }
        expect(await answer(writer.reconnect(port())), "the writer reconnected").toBe("ok");
        if (shape === "self") {
          importer = writer;
          open = writer.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
        }
        await turns(16);
        hold.release();
        const said = await answer(write);
        expect(said, "the resent INSERT answered").not.toBe(null);
        if (open !== null && importer !== null) {
          expect(await within(open, CLOSE_DEADLINE_MS), "the import open answered").toBe(true);
          const id = await open.then(
            (result) => result.value,
            () => null,
          );
          if (typeof id === "string")
            expect(
              await within(
                importer.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise,
                CLOSE_DEADLINE_MS,
              ),
              "the import aborted",
            ).toBe(true);
        }
        await turns(16);
        await reader.connect(port());
        const rows = (await reader.query("SELECT k FROM m")).rows();
        expect(rows, "the INSERT committed once").toEqual([[10]]);
        const error = await write.then(
          () => null,
          (thrown: unknown) => thrown as Error & { effect?: unknown },
        );
        if (error !== null)
          expect(
            error.name === "CommittedWithoutResultError" || error.effect === "unknown",
            `the committed INSERT's answer says it committed or that its effect is unknown: ${String(said)}`,
          ).toBe(true);
      } finally {
        hold?.release();
        vi.restoreAllMocks();
        await within(
          (async () => {
            writer.close();
            other.close();
            reader.close();
            const stop = server.quiesce("closing");
            await stop.drained;
            stop.finish();
            for (const p of ports) p.close();
            await engine.close();
            await h.close();
          })(),
          CLOSE_DEADLINE_MS,
        );
      }
    });
