/**
 * A resent request whose first send may have taken effect, around a snapshot import and a
 * caller's cancel (#93 round 8 review, findings 1 and 2; the lead's round 9 rulings). The law: a
 * request that may already have taken effect is never answered "cancelled before it took effect"
 * or effect `none`; its resend answers the ledger's first answer when the ledger holds it, else
 * `SessionLostError` with effect `unknown`; and no write commits twice.
 *
 * The writer reaches the owner through a relay that can drop the owner's answers on the old
 * connection, which models an answer lost with the connection (the client had already switched
 * to its new port; `ProtocolClient` ignores the old port's later messages). Shapes:
 * - queued: a read R and an autocommit INSERT W are pipelined on session 0. R completes and its
 *   answer is lost; W commits and its answer is lost too. The writer reconnects; R's resend runs
 *   again and is held in its value load, so W's resend waits behind it in the session's queue.
 *   Another client opens an import (its drain marks the queued W cancelled). Then everything is
 *   released.
 * - queuedHeld: `queued` with W held past its commit point in its log append on the old
 *   connection, so W's first send is still in flight when its resend is drained.
 * - queuedCallerCancel: `queued` with no import; the writer's own caller cancels W's queued resend.
 * - recorded: W is held past its commit point, another client opens an import, the old
 *   connection's answers are lost, W commits and records, and only then does the writer
 *   reconnect, so its resend meets the replacement gate with the outcome recorded and no session
 *   on the new connection: it is answered from the ledger record (rows lost only for RETURNING).
 * - txCommit: BEGIN, INSERT, COMMIT on session 1; the COMMIT held past its commit point; another
 *   client opens an import; answers lost; released; the writer reconnects (COMMIT resent).
 * - prepared: a prepared INSERT executed and held past its commit point; another client opens an
 *   import; answers lost; released; the writer reconnects (execute resent).
 * - control: `recorded` with no import.
 * - ackAdvance: no import. A read on session 1 is held; W on session 0 commits and its answer is
 *   lost; the read answers; W's resend acknowledges more than its first send did.
 * Each with and without RETURNING where it applies. Then every import is aborted and a fresh
 * client reads m. Each case asserts that W is in m at most once, and that W was not answered
 * "no effect" (effect none, CancelledError, SnapshotHandleError or RecordedFailureError) when it
 * is in m.
 */
import { expect, it, vi } from "vitest";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import type { OwnerSnapshotOperations } from "../owner/snapshot-connection.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { Harness, autocommit, batch, ints, texts } from "../write/test-support.js";

const DEADLINE = 3000;

const describe = (value: unknown): string => {
  const rows = (value as { rows?: () => unknown[][] } | null)?.rows?.();
  return rows === undefined ? "ok" : `ok ${JSON.stringify(rows).slice(0, 60)}`;
};
const describeError = (error: unknown): string =>
  `${(error as Error).name}(${String((error as { code?: unknown }).code)}, sqlState ${String((error as { sqlState?: unknown }).sqlState)}, effect ${String((error as { effect?: unknown }).effect)}): ${(error as Error).message.slice(0, 100)}`;
const settle = async (work: Promise<unknown>): Promise<string> =>
  Promise.race([
    work.then(describe, describeError),
    new Promise<string>((resolve) => setTimeout(() => resolve("NO ANSWER"), DEADLINE)),
  ]);
const turns = async (count: number): Promise<void> => {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
};

class Hold {
  armed = false;
  reached = false;
  #release: () => void = () => undefined;
  readonly #wait = new Promise<void>((resolve) => {
    this.#release = resolve;
  });
  async pass(): Promise<void> {
    if (!this.armed || this.reached) return;
    this.reached = true;
    await this.#wait;
  }
  release(): void {
    this.armed = false;
    this.#release();
  }
}

type Shape =
  | "queued"
  | "queuedHeld"
  | "recorded"
  | "txCommit"
  | "prepared"
  | "control"
  | "ackAdvance"
  | "queuedCallerCancel";
const cases: Array<{ shape: Shape; returning: boolean }> = [];
for (const shape of [
  "queued",
  "queuedHeld",
  "recorded",
  "txCommit",
  "prepared",
  "control",
  "ackAdvance",
  "queuedCallerCancel",
] as const)
  for (const returning of [false, true])
    if (
      (shape !== "txCommit" && shape !== "ackAdvance" && shape !== "queuedCallerCancel") ||
      !returning
    )
      cases.push({ shape, returning });

for (const { shape, returning } of cases)
  it(`a resent write is answered as its first send's effect: ${shape}${returning ? ", RETURNING" : ""}`, async () => {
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
    const append = new Hold(),
      load = new Hold();
    const appendLog = Object.getOwnPropertyDescriptor(FileStoreSession.prototype, "appendLog")
      ?.value as (this: FileStoreSession, ...args: unknown[]) => Promise<unknown>;
    vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
      this: FileStoreSession,
      ...args: unknown[]
    ) {
      await append.pass();
      return appendLog.apply(this, args);
    } as never);
    // Armed: the next value load of any statement is held, made asynchronous if it was not.
    for (const name of ["loadValues", "loadValuesOf"] as const) {
      const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, name)?.value as (
        this: ChunkReader,
        ...args: unknown[]
      ) => unknown;
      vi.spyOn(ChunkReader.prototype, name).mockImplementation(function (
        this: ChunkReader,
        ...args: unknown[]
      ) {
        const result = original.apply(this, args) as Promise<void> | void;
        if (!load.armed || load.reached) return result;
        return Promise.resolve(result).then(() => load.pass());
      });
    }
    const server = new OwnerServer(engine, { ownerId: "o", epoch: 1, build: "t", snapshots });
    const ports: MessagePort[] = [];
    const direct = (): MessagePort => {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      return port2;
    };
    /** A relay between the owner and the writer's first connection: owner answers whose seq is in
     * `drop` (or every answer once `dropAll`) never reach the writer. */
    const drop = new Set<number>();
    const dropTexts = new Set<string>();
    const droppedDone = new Set<number>();
    let dropAll = false;
    const texts0 = new Map<string, number>();
    const relayed = (): MessagePort => {
      const owner = new MessageChannel(),
        client = new MessageChannel();
      ports.push(owner.port1, owner.port2, client.port1, client.port2);
      server.accept(owner.port1);
      owner.port2.onmessage = (event: MessageEvent) => {
        const data = event.data as { t?: unknown; seq?: unknown };
        const seq = data.seq;
        if (dropAll || (typeof seq === "number" && drop.has(seq))) {
          if (
            typeof seq === "number" &&
            (data.t === "done" || data.t === "value" || data.t === "error")
          )
            droppedDone.add(seq);
          return;
        }
        client.port1.postMessage(event.data);
      };
      client.port1.onmessage = (event: MessageEvent) => {
        const data = event.data as { t?: string; seq?: number; text?: string | null };
        if (typeof data.seq === "number") {
          texts0.set(String(data.text ?? data.t), data.seq);
          if (typeof data.text === "string" && dropTexts.has(data.text)) drop.add(data.seq);
        }
        owner.port2.postMessage(event.data);
      };
      return client.port2;
    };
    const waitDroppedDone = async (key: string): Promise<void> => {
      const deadline = Date.now() + DEADLINE;
      while (Date.now() < deadline) {
        const seq = texts0.get(key);
        if (seq !== undefined && droppedDone.has(seq)) return;
        await turns(1);
      }
    };
    const writer = new ProtocolClient(),
      other = new ProtocolClient();
    const record: Record<string, string> = { shape, returning: String(returning) };
    const ret = returning ? " RETURNING k" : "";
    let open: Promise<{ value?: unknown }> | null = null;
    let write: Promise<unknown>;
    let read: Promise<unknown> | null = null;
    try {
      await writer.connect(relayed());
      await other.connect(direct());
      await writer.query("CREATE TABLE t (k int, v text)");
      await writer.query("CREATE TABLE m (k int)");
      const table = h.path.catalog.tables.find((def) => def.name === "t");
      if (table === undefined) throw new Error("table t missing");
      for (const [k, v] of [
        [1, "x".repeat(1 << 20)],
        [2, "y"],
      ] as const)
        await autocommit(h.path, (s) =>
          s.table(table.id).insert(batch(ints([k]), texts([v])), null),
        );
      publish();
      await h.path.quiesce();
      // Non-pushable predicate so the scan must load the out-of-line value for the test hold.
      const readText = "SELECT k FROM t WHERE v || '' = 'y'";
      const writeText = `INSERT INTO m VALUES (10)${ret}`;

      if (shape === "queued" || shape === "queuedHeld" || shape === "queuedCallerCancel") {
        // R then W on session 0; both answers lost on the old connection.
        append.armed = shape === "queuedHeld";
        dropTexts.add(readText);
        dropTexts.add(writeText);
        read = writer.query(readText);
        void read.catch(() => undefined);
        write = writer.query(writeText);
        void write.catch(() => undefined);
        for (
          let i = 0;
          i < 200 && (texts0.get(readText) === undefined || texts0.get(writeText) === undefined);
          i++
        )
          await turns(1);
        record.seqs = `${String(texts0.get(readText))},${String(texts0.get(writeText))}`;
        if (shape === "queuedHeld") {
          for (let i = 0; i < 200 && !append.reached; i++) await turns(1);
          record.writeHeld = String(append.reached);
        } else await waitDroppedDone(writeText);
        record.readAnsweredBefore = String(
          await Promise.race([
            read.then(
              () => true,
              () => true,
            ),
            turns(4).then(() => false),
          ]),
        );
        load.armed = true;
        record.reconnect = await settle(writer.reconnect(direct()));
        for (let i = 0; i < 200 && !load.reached; i++) await turns(1);
        record.readResendHeld = String(load.reached);
        if (shape === "queuedCallerCancel") {
          // No import: the writer's own caller cancels the queued resend (a cancel message).
          const wSeq = texts0.get(writeText);
          if (wSeq !== undefined) writer.cancel(wSeq);
        } else open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
        await turns(32);
        load.release();
        append.release();
      } else if (shape === "recorded" || shape === "control") {
        append.armed = true;
        write = writer.query(writeText);
        void write.catch(() => undefined);
        for (let i = 0; i < 200 && !append.reached; i++) await turns(1);
        record.writeHeld = String(append.reached);
        if (shape === "recorded") {
          open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
          await turns(16);
        }
        dropAll = true;
        append.release();
        await waitDroppedDone(writeText);
        record.admittedBeforeReconnect = String(admitted);
        record.reconnect = await settle(writer.reconnect(direct()));
      } else if (shape === "ackAdvance") {
        // No import. A read on session 1 is held; the INSERT on session 0 commits and its answer is
        // lost; then the read answers, so the INSERT's resend acknowledges more than its own send
        // did (the ledger's `#acknowledge` runs again with a higher resolvedThrough).
        await writer.begin(1, true);
        load.armed = true;
        read = writer.query(readText, [], { session: 1 });
        void read.catch(() => undefined);
        for (let i = 0; i < 200 && !load.reached; i++) await turns(1);
        record.readHeld = String(load.reached);
        dropTexts.add(writeText);
        write = writer.query(writeText);
        void write.catch(() => undefined);
        await waitDroppedDone(writeText);
        load.release();
        record.readBeforeReconnect = await settle(read);
        record.reconnect = await settle(writer.reconnect(direct()));
      } else if (shape === "txCommit") {
        await writer.begin(1);
        await writer.query("INSERT INTO m VALUES (10)", [], { session: 1 });
        append.armed = true;
        write = writer.commit(1);
        void write.catch(() => undefined);
        for (let i = 0; i < 200 && !append.reached; i++) await turns(1);
        record.writeHeld = String(append.reached);
        open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
        await turns(16);
        dropAll = true;
        append.release();
        await waitDroppedDone("commit");
        record.reconnect = await settle(writer.reconnect(direct()));
      } else {
        const prepared = await writer.prepare(`INSERT INTO m VALUES ($1)${ret}`);
        append.armed = true;
        write = writer.execute(prepared.id, [10]);
        void write.catch(() => undefined);
        for (let i = 0; i < 200 && !append.reached; i++) await turns(1);
        record.writeHeld = String(append.reached);
        open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
        await turns(16);
        dropAll = true;
        append.release();
        await waitDroppedDone("statement");
        record.reconnect = await settle(writer.reconnect(direct()));
      }
      if (read !== null) record.read = await settle(read);
      record.write = await settle(write);
      if (open !== null) {
        record.open = await settle(open);
        const id = await open.then(
          (r) => r.value,
          () => null,
        );
        if (typeof id === "string")
          record.abort = await settle(
            other.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise,
          );
      }
      await turns(16);
      const fresh = new ProtocolClient();
      await fresh.connect(direct());
      record.table = await settle(fresh.query("SELECT k FROM m ORDER BY k"));
      fresh.close();
    } finally {
      load.release();
      append.release();
      vi.restoreAllMocks();
      writer.close();
      other.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const p of ports) p.close();
      await engine.close();
      await h.close();
    }
    // Check the intended schedule before its effect law: a missed hold, failed import, or
    // unreadable table must not turn a would-be failure into a passing probe.
    const trace = JSON.stringify(record);
    expect(record.reconnect, trace).toBe("ok");
    if (shape === "queued" || shape === "queuedHeld" || shape === "queuedCallerCancel") {
      expect(record.readResendHeld, trace).toBe("true");
      expect(record.readAnsweredBefore, trace).toBe("false");
    }
    if (shape === "ackAdvance") {
      expect(record.readHeld, trace).toBe("true");
      expect(record.readBeforeReconnect, trace).toBe("ok [[2]]");
    }
    if (shape !== "control" && shape !== "ackAdvance" && shape !== "queuedCallerCancel")
      expect(record.abort, trace).toBe("ok []");
    if (record.writeHeld !== undefined) expect(record.writeHeld, trace).toBe("true");
    if (shape === "recorded") expect(record.admittedBeforeReconnect, trace).toBe("1");
    expect(record.table, trace).toBe("ok [[10]]");
    const said = record.write;
    // Answered from the ledger record (no plan on the new connection): rows lost only if W
    // returned them; a plain INSERT is replayed with its counts.
    if (shape === "recorded")
      expect(said, trace).toMatch(returning ? /^CommittedWithoutResultError\(/u : /^ok(?: |$)/u);
    expect(said, trace).toMatch(
      /^(?:ok(?: |$)|CommittedWithoutResultError\(|SessionLostError\([^)]*effect unknown\))/u,
    );
  });

/**
 * A request delivered twice on one connection with `retry: false` after it committed (#93 round 9
 * review). `ProtocolClient` never does this, but the owner's contract is the ledger's, not the
 * sender's flag: a duplicate whose outcome the ledger holds took effect, so the replacement gate
 * and the queued-cancel gate must not answer it "nothing took effect" (SnapshotHandleError,
 * CancelledError). Shapes: control (no gate), replacement (an import is open when the duplicate
 * arrives), queuedCancel (the duplicate queues behind a held read and is cancelled there).
 */
it.each(["control", "replacement", "queuedCancel"] as const)(
  "a committed write delivered again without retry is answered from the ledger: %s",
  async (shape) => {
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
    const snapshots: OwnerSnapshotOperations = {
      governor: h.governor,
      exportMinimumBytes: 0,
      export: () => Promise.reject(new Error("no export here")),
      importGrants: [],
      async import(source) {
        for await (const chunk of source) void chunk;
      },
    };
    const load = new Hold();
    for (const name of ["loadValues", "loadValuesOf"] as const) {
      const original = Object.getOwnPropertyDescriptor(ChunkReader.prototype, name)?.value as (
        this: ChunkReader,
        ...args: unknown[]
      ) => unknown;
      vi.spyOn(ChunkReader.prototype, name).mockImplementation(function (
        this: ChunkReader,
        ...args: unknown[]
      ) {
        const result = original.apply(this, args) as Promise<void> | void;
        if (!load.armed || load.reached) return result;
        return Promise.resolve(result).then(() => load.pass());
      });
    }
    const server = new OwnerServer(engine, { ownerId: "o", epoch: 1, build: "t", snapshots });
    const ports: MessagePort[] = [];
    const direct = (): MessagePort => {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      return port2;
    };
    // The writer's only connection, through a relay that keeps what it sent by text and every
    // owner answer by seq, drops the answers of `dropText`, and lets the test post to the owner.
    const writeText = "INSERT INTO m VALUES (10)";
    // Non-pushable predicate so the scan must load the out-of-line value for the test hold.
    const readText = "SELECT k FROM t WHERE v || '' = 'y'";
    const sent = new Map<string, Record<string, unknown>>();
    const answers = new Map<number, string[]>();
    const owner = new MessageChannel(),
      client = new MessageChannel();
    ports.push(owner.port1, owner.port2, client.port1, client.port2);
    server.accept(owner.port1);
    let dropSeq: number | null = null;
    owner.port2.onmessage = (event: MessageEvent) => {
      const data = event.data as { t: string; seq?: unknown; error?: { name?: string } };
      if (typeof data.seq === "number") {
        const said = data.t === "error" ? `error ${String(data.error?.name)}` : data.t;
        answers.set(data.seq, [...(answers.get(data.seq) ?? []), said]);
        if (data.seq === dropSeq) return;
      }
      client.port1.postMessage(event.data);
    };
    client.port1.onmessage = (event: MessageEvent) => {
      const data = event.data as Record<string, unknown>;
      if (typeof data.text === "string") {
        sent.set(data.text, data);
        if (data.text === writeText && shape === "queuedCancel" && typeof data.seq === "number")
          dropSeq = data.seq;
      }
      owner.port2.postMessage(event.data);
    };
    const writer = new ProtocolClient(),
      other = new ProtocolClient();
    const record: Record<string, string> = { shape };
    let open: Promise<{ value?: unknown }> | null = null;
    try {
      await writer.connect(client.port2);
      await other.connect(direct());
      await writer.query("CREATE TABLE t (k int, v text)");
      await writer.query("CREATE TABLE m (k int)");
      const table = h.path.catalog.tables.find((def) => def.name === "t");
      if (table === undefined) throw new Error("table t missing");
      for (const [k, v] of [
        [1, "x".repeat(1 << 20)],
        [2, "y"],
      ] as const)
        await autocommit(h.path, (s) =>
          s.table(table.id).insert(batch(ints([k]), texts([v])), null),
        );
      publish();
      await h.path.quiesce();
      // queuedCancel: W's answer is dropped, so the writer's later read does not acknowledge W
      // and the ledger still holds W's outcome when the duplicate arrives.
      const first = writer.query(writeText);
      void first.catch(() => undefined);
      if (shape === "queuedCancel") await turns(64);
      else record.first = await settle(first);
      const captured = sent.get(writeText);
      if (captured === undefined) throw new Error("W not captured");
      const seq = captured.seq as number;
      const again = { ...captured, retry: false };
      if (shape === "replacement") {
        open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
        await turns(16);
      }
      let read: Promise<unknown> | null = null;
      if (shape === "queuedCancel") {
        load.armed = true;
        read = writer.query(readText);
        void read.catch(() => undefined);
        for (let i = 0; i < 200 && !load.reached; i++) await turns(1);
        record.readHeld = String(load.reached);
      }
      record.ledgerHeld = String(engine.ledger.recorded(writer.clientId, seq) !== undefined);
      owner.port2.postMessage(again);
      if (shape === "queuedCancel") {
        await turns(8);
        owner.port2.postMessage({ t: "cancel", target: seq, close: false });
        await turns(8);
        load.release();
        if (read !== null) record.read = await settle(read);
      }
      await turns(64);
      record.duplicate = JSON.stringify((answers.get(seq) ?? []).slice(1));
      if (open !== null) {
        const id = await open.then(
          (r) => r.value,
          () => null,
        );
        if (typeof id === "string")
          record.abort = await settle(
            other.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise,
          );
      }
      await turns(16);
      const fresh = new ProtocolClient();
      await fresh.connect(direct());
      record.table = await settle(fresh.query("SELECT k FROM m ORDER BY k"));
      fresh.close();
    } finally {
      load.release();
      vi.restoreAllMocks();
      writer.close();
      other.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const p of ports) p.close();
      await engine.close();
      await h.close();
    }
    const trace = JSON.stringify(record);
    // The schedule first: a missed hold or a forgotten outcome must not pass as a correct answer.
    if (shape === "queuedCancel") expect(record.readHeld, trace).toBe("true");
    if (shape === "replacement") expect(record.abort, trace).toBe("ok []");
    expect(record.ledgerHeld, trace).toBe("true");
    expect(record.table, trace).toBe("ok [[10]]");
    // W committed and returned no rows: its duplicate is replayed from the ledger, never "no effect".
    expect(record.duplicate, trace).toBe('["done"]');
  },
);

/**
 * A committed RETURNING write whose duplicate no longer plans: another client renamed the
 * returned column before the duplicate arrived (#93 round 9 review). The law (owner/protocol.ts
 * "Exactly-once", next/README.md): a committed replay whose caller asked for RETURNING rows gets
 * `CommittedWithoutResultError`, never a result with no rows. Whether rows were returned is the
 * commit's own fact, kept with its outcome; it does not depend on the duplicate still planning.
 * Shapes: W as SQL text or as a prepared statement; its duplicate as the client's resend after a
 * reconnect, or as the same message delivered again on the same connection. A plain INSERT
 * (no RETURNING) is the control: its duplicate is replayed as done. A plain INSERT that names the
 * renamed column no longer plans either: its duplicate is replayed with the command tag and row
 * count the commit recorded, never the request kind ("STATEMENT", which `affectedRows` reads as
 * no row count).
 */
const renamed: Array<{
  form: "text" | "prepared" | "plain" | "named";
  path: "resend" | "duplicate";
}> = [
  { form: "text", path: "resend" },
  { form: "text", path: "duplicate" },
  { form: "prepared", path: "resend" },
  { form: "prepared", path: "duplicate" },
  { form: "plain", path: "duplicate" },
  { form: "named", path: "duplicate" },
];
it.each(renamed)(
  "a committed write's duplicate after its column was renamed: $form, $path",
  async ({ form, path }) => {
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
    const server = new OwnerServer(engine, { ownerId: "o", epoch: 1, build: "t" });
    const ports: MessagePort[] = [];
    const direct = (): MessagePort => {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      return port2;
    };
    // The writer's first connection goes through a relay that drops W's answers (so the writer
    // resends it after a reconnect), keeps W's message, and keeps every owner answer by seq.
    let armed = false;
    let captured: Record<string, unknown> | null = null;
    const answers = new Map<number, string[]>();
    const owner = new MessageChannel(),
      client = new MessageChannel();
    ports.push(owner.port1, owner.port2, client.port1, client.port2);
    server.accept(owner.port1);
    owner.port2.onmessage = (event: MessageEvent) => {
      const data = event.data as {
        t: string;
        seq?: unknown;
        error?: { name?: string };
        summary?: { replayed?: boolean; command?: string; rowCount?: number };
      };
      if (typeof data.seq === "number") {
        // A replayed `done` also says its command tag and row count (the ledger's record).
        const said =
          data.t === "error"
            ? `error ${String(data.error?.name)}`
            : data.t === "done" && data.summary?.replayed === true
              ? `done ${String(data.summary.command)} ${String(data.summary.rowCount)}`
              : data.t;
        answers.set(data.seq, [...(answers.get(data.seq) ?? []), said]);
        if (data.seq === captured?.seq) return;
      }
      client.port1.postMessage(event.data);
    };
    client.port1.onmessage = (event: MessageEvent) => {
      const data = event.data as Record<string, unknown>;
      if (armed && data.t === "statement" && captured === null) captured = data;
      owner.port2.postMessage(event.data);
    };
    const writer = new ProtocolClient(),
      other = new ProtocolClient();
    const record: Record<string, string> = { form, path };
    try {
      await writer.connect(client.port2);
      await other.connect(direct());
      await writer.query("CREATE TABLE m (k int)");
      const text =
        form === "named"
          ? "INSERT INTO m (k) VALUES ($1)"
          : `INSERT INTO m VALUES ($1)${form === "plain" ? "" : " RETURNING k"}`;
      const prepared = form === "prepared" ? await writer.prepare(text) : null;
      armed = true;
      const write =
        prepared === null ? writer.query(text, [10]) : writer.execute(prepared.id, [10]);
      void write.catch(() => undefined);
      await turns(64);
      const w = captured as Record<string, unknown> | null;
      if (w === null) throw new Error("W not captured");
      const seq = w.seq as number;
      const ends = (said: string) => said === "done" || said.startsWith("error");
      const first = () => (answers.get(seq) ?? []).findIndex(ends);
      record.first = (answers.get(seq) ?? [])[first()] ?? "none";
      record.rename = await settle(other.query("ALTER TABLE m RENAME COLUMN k TO j"));
      if (path === "resend") {
        record.reconnect = await settle(writer.reconnect(direct()));
        record.write = await settle(write);
      } else {
        owner.port2.postMessage({ ...w, retry: false });
        await turns(64);
        record.duplicate = JSON.stringify((answers.get(seq) ?? []).slice(first() + 1));
      }
      record.table = await settle(other.query("SELECT j FROM m"));
    } finally {
      writer.close();
      other.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const p of ports) p.close();
      await engine.close();
      await h.close();
    }
    const trace = JSON.stringify(record);
    // The schedule first: W committed once and was answered on the old connection only.
    expect(record.first, trace).toBe("done");
    expect(record.rename, trace).toMatch(/^ok/u);
    expect(record.table, trace).toBe("ok [[10]]");
    if (path === "resend") {
      expect(record.reconnect, trace).toBe("ok");
      expect(record.write, trace).toMatch(/^CommittedWithoutResultError\(/u);
    } else
      expect(record.duplicate, trace).toBe(
        // A plain INSERT is replayed with the tag and count the ledger recorded, planned or not.
        form === "plain" || form === "named"
          ? '["done INSERT 1"]'
          : '["error CommittedWithoutResultError"]',
      );
  },
);

/**
 * A resend that meets the replacement gate with its outcome recorded is answered from the ledger
 * record alone (the lead's ruling on #93 round 9 review): the new connection has no session, so
 * nothing plans, and none is needed. A plain write gets `done` with its recorded counts (replayed);
 * a write that returned rows gets `CommittedWithoutResultError`; a recorded failure gets
 * `RecordedFailureError`. Shapes: W is a plain INSERT, an INSERT … RETURNING, or an INSERT whose
 * first send failed (a duplicate key). W's answer is lost on the old connection; another client
 * opens an import; the writer reconnects and resends W.
 */
it.each(["plain", "returning", "failed"] as const)(
  "a resend refused by a replacement is answered from the ledger record: %s",
  async (form) => {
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
    const snapshots: OwnerSnapshotOperations = {
      governor: h.governor,
      exportMinimumBytes: 0,
      export: () => Promise.reject(new Error("no export here")),
      importGrants: [],
      async import(source) {
        for await (const chunk of source) void chunk;
      },
    };
    const server = new OwnerServer(engine, { ownerId: "o", epoch: 1, build: "t", snapshots });
    const ports: MessagePort[] = [];
    const direct = (): MessagePort => {
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      return port2;
    };
    // The writer's first connection: W's answers never reach it.
    const writeText = `INSERT INTO m VALUES (10)${form === "returning" ? " RETURNING k" : ""}`;
    let wSeq: number | null = null;
    const owner = new MessageChannel(),
      client = new MessageChannel();
    ports.push(owner.port1, owner.port2, client.port1, client.port2);
    server.accept(owner.port1);
    owner.port2.onmessage = (event: MessageEvent) => {
      if ((event.data as { seq?: unknown }).seq === wSeq) return;
      client.port1.postMessage(event.data);
    };
    client.port1.onmessage = (event: MessageEvent) => {
      const data = event.data as { seq?: unknown; text?: unknown };
      if (data.text === writeText && typeof data.seq === "number") wSeq = data.seq;
      owner.port2.postMessage(event.data);
    };
    const writer = new ProtocolClient(),
      other = new ProtocolClient();
    const record: Record<string, string> = { form };
    try {
      await writer.connect(client.port2);
      await other.connect(direct());
      await writer.query("CREATE TABLE m (k int PRIMARY KEY)");
      // The failed form's W meets a row already there: its first send fails, and is recorded.
      if (form === "failed") await other.query("INSERT INTO m VALUES (10)");
      const write = writer.query(writeText);
      void write.catch(() => undefined);
      await turns(64);
      const seq = wSeq as number | null;
      if (seq === null) throw new Error("W not captured");
      record.recorded = String(engine.ledger.recorded(writer.clientId, seq)?.kind);
      const open = other.send({ t: "admin", op: "snapshotImportOpen", args: [] }).promise;
      await turns(16);
      record.reconnect = await settle(writer.reconnect(direct()));
      record.write = await Promise.race([
        write.then(
          (value) => {
            const summary = (
              value as {
                summary: { replayed: boolean; command: string; rowCount: number; counts: unknown };
              }
            ).summary;
            return `ok replayed=${String(summary.replayed)} ${summary.command} ${String(summary.rowCount)} counts=${JSON.stringify(summary.counts)}`;
          },
          (error: unknown) => (error as Error).name,
        ),
        new Promise<string>((resolve) => setTimeout(() => resolve("NO ANSWER"), DEADLINE)),
      ]);
      const id = await open.then(
        (r) => r.value,
        () => null,
      );
      if (typeof id === "string")
        record.abort = await settle(
          other.send({ t: "admin", op: "snapshotImportAbort", args: [id] }).promise,
        );
      await turns(16);
      const fresh = new ProtocolClient();
      await fresh.connect(direct());
      record.table = await settle(fresh.query("SELECT k FROM m"));
      fresh.close();
    } finally {
      writer.close();
      other.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      for (const p of ports) p.close();
      await engine.close();
      await h.close();
    }
    const trace = JSON.stringify(record);
    // The schedule first: W's outcome was recorded before the resend, which met the import.
    expect(record.recorded, trace).toBe(form === "failed" ? "failed" : "committed");
    expect(record.reconnect, trace).toBe("ok");
    expect(record.abort, trace).toBe("ok []");
    expect(record.table, trace).toBe("ok [[10]]");
    expect(record.write, trace).toBe(
      form === "plain"
        ? 'ok replayed=true INSERT 1 counts={"m":1}'
        : form === "returning"
          ? "CommittedWithoutResultError"
          : "RecordedFailureError",
    );
  },
);
