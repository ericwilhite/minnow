/**
 * An owner's close resolves only once every statement it ran has given its resources back and
 * ended its reads. A client query suspended while its scan streams a recent 1 MiB value, when the
 * owner closes (or the client closes first): the connection's drain waited for the run's
 * delivery, not its retirement (`run.cleaned`, `Execution.settled()`), so the close resolved with
 * the scan's grant still holding 25,765,932 B (25,917,768 B in all). A modification's source scan
 * held mid value load: its run had no `cleaned` at all (owner/compose.ts), and a trigger-firing
 * statement's input registered its read on a signal nothing awaited (owner/native-input.ts), so
 * the close resolved while the read still ran. After a write-path failure (the device gone), a
 * strict statement's durability wait rejects: its stream ended without cancelling the rest of the
 * run's result, so the run never retired and the owner's close, which waits for it, never
 * resolved (main closed and left the result's 1,048,576 B charged). When the rest of that result
 * was larger than its window, the stream awaited the run's end before cancelling it, and the run
 * waited for window credit nobody gave: the statement never answered and kept its window until
 * the connection ended. A snapshot import (a close of the old store) was admitted while a
 * statement it cancelled was still reading. Law: once close() resolves, owner or client, every
 * grant is closed, the governor holds nothing, and no read a statement started is still running
 * (owner/server.ts `isDrained`); the close resolves; a statement that fails answers with its
 * error and gives its memory back as it ends; an import replaces the store only once no read a
 * statement started on it is running. Every wait here has a deadline asserted, never the test's
 * timeout.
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
Governor.observeHoldings = (grant, delta) => {
  held.set(grant, (held.get(grant) ?? 0) + delta);
};
// Each case sees only its own grants: one a failed case leaked cannot fail the next.
beforeEach(() => {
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

/** The device goes away: every log append fails from now on, so the next commit fails the write
 * path (`WritePathFailedError`) and every later durability wait rejects. */
function loseDevice(): void {
  vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(() =>
    Promise.reject(new Error("the device is gone")),
  );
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
      if (close === null) {
        client.close();
        await engine.close();
        await h.close();
      } else await within(close, 0);
    }
  },
);

// A snapshot import replaces the store: a close of the old one. It cancels every statement on the
// connections it keeps open, and must not be admitted while a cancelled statement still reads.
it("a snapshot import is admitted only once a query it cancelled has stopped reading", async () => {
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
  let readHeld = false;
  const imports: Array<{ readHeld: boolean; holdings: Record<string, number> }> = [];
  // Stands in for the native import: records when the store would be replaced.
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    export: () => Promise.reject(new Error("no export here")),
    importGrants: [],
    async import(source) {
      imports.push({ readHeld, holdings: queryHoldings() });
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
  let hold: Hold | null = null,
    close: Promise<void> | null = null;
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
    hold = holdStream();
    const query = reader.query(SELECT, [], { session: 1 });
    query.catch(() => undefined);
    expect(await reachedBefore(hold, query), "the hold was reached before the query ended").toBe(
      true,
    );
    readHeld = true;
    const open = importer.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
    open.catch(() => undefined);
    await turns(64);
    expect(imports, "imports admitted while the cancelled query reads").toEqual([]);
    readHeld = false;
    hold.release();
    hold = null;
    expect(await within(open, CLOSE_DEADLINE_MS), "the import opened").toBe(true);
    const { value: id } = await open;
    if (typeof id !== "string") throw new TypeError("An import handle is a string");
    expect(imports).toEqual([{ readHeld: false, holdings: {} }]);
    const abort = importer.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise;
    expect(await within(abort, CLOSE_DEADLINE_MS), "the import aborted").toBe(true);
    let usedAtClose: number | null = null;
    close = (async () => {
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
    void close.catch(() => undefined);
    expect(await within(close, CLOSE_DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
  } finally {
    hold?.release();
    vi.restoreAllMocks();
    if (close === null) {
      reader.close();
      importer.close();
      await engine.close();
      await h.close();
    } else await within(close, 0);
  }
});
