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
 * resolved (main closed and left the result's 1,048,576 B charged). Law: once close() resolves,
 * owner or client, every grant is closed, the governor holds nothing, and no read a statement
 * started is still running (owner/server.ts `isDrained`); and the close resolves.
 */
import { expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import { createLowerer } from "../lower/create.js";
import { chunkReads } from "../exec/scan.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import { OwnerServer } from "../owner/server.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { Harness, autocommit, batch, ints, texts } from "../write/test-support.js";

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

/** The device goes away: every log append fails from now on, so the next commit fails the write
 * path (`WritePathFailedError`) and every later durability wait rejects. */
function loseDevice(): void {
  vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(() =>
    Promise.reject(new Error("the device is gone")),
  );
}

interface Case {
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
}

const SELECT = "SELECT v FROM t",
  COPY = "INSERT INTO u SELECT k, v FROM t",
  TRIGGER = "CREATE TRIGGER keep AFTER INSERT ON u BEGIN INSERT INTO log VALUES (NEW.k); END";

const cases: readonly Case[] = [
  {
    name: "a query's stream, held mid-read",
    closing: "owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
  },
  {
    name: "a query's stream, held mid-read",
    closing: "client then owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
  },
  {
    name: "an autocommit write's source, held mid-read",
    closing: "owner",
    setup: [],
    mode: "stored",
    sql: COPY,
  },
  {
    name: "a transaction's write's source, held mid-read",
    closing: "owner",
    setup: [],
    mode: "transaction",
    sql: COPY,
  },
  {
    // A table with a trigger: the statement runs as a native command (owner/native-input.ts).
    name: "a trigger-firing write's source, held mid-read",
    closing: "owner",
    setup: ["CREATE TABLE log (k int)", TRIGGER],
    mode: "stored",
    sql: COPY,
  },
  {
    // A read-only transaction's snapshot predates the failure: its query streams, and its first
    // frame's durability wait rejects.
    name: "a query that failed on a failed write path",
    closing: "owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
    failure: "before",
  },
  {
    name: "a query that failed on a failed write path",
    closing: "client then owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
    failure: "before",
  },
  {
    // Streaming when the write path fails: its next frame's durability wait rejects.
    name: "a query held mid-read while the write path fails, then failed",
    closing: "owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
    failure: "mid-read",
  },
  {
    // Held mid-stream when the owner starts closing; the write path fails before the read ends.
    name: "a query held mid-read while the write path fails",
    closing: "owner",
    setup: [],
    mode: "recent",
    sql: SELECT,
    failure: "during",
  },
];

it.each(cases)(
  "an owner close ($closing closing) resolves, holding nothing, only once $name has ended",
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
        await expect(client.query("INSERT INTO u VALUES (0, 'z')")).rejects.toThrow(
          "close and reopen the database",
        );
        await expect(client.query(c.sql, [], { session: 1 })).rejects.toThrow(
          "close and reopen the database",
        );
      } else {
        hold = c.mode === "recent" ? holdStream() : holdValueLoad();
        const query = client.query(c.sql, [], c.mode === "stored" ? {} : { session: 1 });
        query.catch(() => undefined);
        await hold.reached;
        if (c.failure === "mid-read") {
          loseDevice();
          await expect(client.query("INSERT INTO u VALUES (0, 'z')")).rejects.toThrow(
            "close and reopen the database",
          );
          hold.release();
          hold = null;
          await expect(query).rejects.toThrow("close and reopen the database");
        }
      }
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
          await expect(
            autocommit(h.path, (statement) =>
              statement.table(table.id).insert(batch(ints([3]), texts(["z"])), null),
            ),
          ).rejects.toThrow("close and reopen the database");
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
