/**
 * Generated close and replacement histories through the real `OwnerServer` and `ProtocolClient`
 * over `MessageChannel`s (#93). Rounds 2 to 5 of #93 each found a new way for an owner close or a
 * snapshot import to hang or to finish while a statement still read, each in a shape no pinned
 * case had; this property draws the shapes instead.
 *
 * A history starts on three clients. Clients 0 and 1 each hold two read-only transactions:
 * session 1 took its snapshot before the table's 1 MiB value was published (its reads stream the
 * value through the published group's pages), session 2 after small rows were written that stay
 * in the memtable (its reads finish synchronously). Client 2 has no read-only session. In order:
 *
 * - some clients complete an export first (as `exportSnapshot` does), which leaves their
 *   connection a snapshot transport;
 * - the write path may fail (the device is lost: every log append rejects) before the blockers;
 * - up to three blockers: a read of the 1 MiB value through session 1 (held mid-stream or not), a
 *   result larger than its window, a stored read (held in its value load or not), a small memtable
 *   read, a commit (held past its commit point in its log append or not), or an `INSERT … SELECT`
 *   of the stored value (held in its source's value load or not): autocommit, into a table with a
 *   trigger (a native command's input), or inside a read-write transaction (session 3);
 * - the write path may fail after them, while they are held;
 * - a wave of imports, client ends, an owner close, aborted imports, connections accepted before
 *   their hello is read and greeted later, reconnects (the old connection dropped while what it
 *   ran still runs, an import on the new one), two-import cycles (an import whose client ends, then
 *   a new client's import, behind another client's held commit), late hellos (a connection
 *   accepted, then an import opened and its client ended or the import aborted, and only then
 *   the hello read), cancellations, commits and probes of a transaction's state, in drawn order,
 *   with every hold released at a drawn point of it (or after it).
 *
 * The snapshot operations are stubs that record when the native import would replace the store,
 * so nothing is ever replaced.
 *
 * Law (owner/server.ts `isDrained` and `reserveReplacement`, the lead's rulings on #93):
 * - once its holds are released, every request a client made answers within a deadline, with a
 *   typed error when it fails (an `Error` with a string `code`), and the owner's close resolves
 *   within the deadline, after which the governor holds 0 B;
 * - an import is admitted only once no read a statement started is running and no commit is in
 *   flight (no statement grant holds bytes and no hold is reached and unreleased);
 * - nothing was replaced, so no client is told the database was replaced;
 * - with no owner close and the device intact, the database serves its clients again once the
 *   history settles: every client the history did not end answers `SELECT 1` (after one
 *   reconnect, when a replacement's end reset it), and a new client is served and a new import
 *   admitted (the lead's ruling on #93 round 7: a typed answer alone does not satisfy this);
 * - no statement answers 57014 (the query was cancelled) unless someone cancelled it, with one
 *   exemption (see the check);
 * - an error inside a transaction aborts it, as in PostgreSQL ("When an error occurs within a
 *   transaction block the transaction is not ended, but instead goes into an aborted state",
 *   https://www.postgresql.org/docs/current/tutorial-transactions.html): every later statement
 *   of the session answers 25P02 until the session is lost.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, OWNER_CLOSE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor, type Grant } from "../memory/governor.js";
import { ProtocolClient } from "../owner/client.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import type { OwnerSnapshotOperations } from "../owner/snapshot-connection.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { Harness, autocommit, batch, ints, texts } from "../write/test-support.js";

/** Far above any answer or close once its holds are released (a few ms here), far below the
 * test's timeout: a request or close that never ends fails by assertion. */
const DEADLINE_MS = 5000;

// Statement grants' holdings, per history: a grant counts only in the history that charged it
// first, so a failed history's late releases cannot reach the next one.
const held = new Map<Grant, number>();
const chargedIn = new WeakMap<Grant, number>();
let currentHistory = 0;
Governor.observeHoldings = (grant, delta) => {
  if (!chargedIn.has(grant)) chargedIn.set(grant, currentHistory);
  if (chargedIn.get(grant) !== currentHistory) return;
  held.set(grant, (held.get(grant) ?? 0) + delta);
};
afterAll(() => {
  Governor.observeHoldings = null;
});

/** What the statements' grants hold now, by label. */
function queryHoldings(): Record<string, number> {
  const out: Record<string, number> = {};
  for (const [grant, bytes] of held)
    if (bytes !== 0 && grant.label.startsWith("query#")) out[grant.label] = bytes;
  return out;
}

const turns = async (count: number): Promise<void> => {
  for (let i = 0; i < count; i++) await new Promise((resolve) => setImmediate(resolve));
};

/** Whether `work` settles within `ms`. */
const within = (work: Promise<unknown>, ms: number): Promise<boolean> =>
  Promise.race([
    work.then(
      () => true,
      () => true,
    ),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
  ]);

/** A hold on the first operation of its kind after it is armed, until released. */
class Hold {
  armed = false;
  reached = false;
  released = false;
  #release: () => void = () => undefined;
  readonly #wait = new Promise<void>((resolve) => {
    this.#release = resolve;
  });
  /** Holds the caller here when armed and not used yet. */
  async pass(): Promise<void> {
    if (!this.armed || this.reached || this.released) return;
    this.reached = true;
    await this.#wait;
  }
  release(): void {
    this.released = true;
    this.#release();
  }
  /** Reached and not released: what it holds is in flight. */
  get holding(): boolean {
    return this.reached && !this.released;
  }
}

type Client = 0 | 1 | 2;
const CLIENTS = [0, 1, 2] as const;

interface Blocker {
  /** recent: session 1's read of the 1 MiB value (streamed); wide: session 1's result of about
   * 8 MiB, beyond its 2 MiB window; stored: an autocommit read of the stored value (its value
   * load); small: session 2's read of memtable rows; commit: an autocommit INSERT; copy: an
   * autocommit `INSERT … SELECT` of the stored value (a modification's source scan, in its value
   * load); triggerCopy: the same into a table with a trigger (a native command's input); txCopy:
   * the copy inside a read-write transaction (session 3, rolled back after it). */
  readonly kind:
    "recent" | "wide" | "stored" | "small" | "commit" | "copy" | "triggerCopy" | "txCopy";
  readonly client: Client;
  /** Hold it: mid-stream (recent, wide), in its value load (stored and the copies), or in its log
   * append (commit). A small read is never held: it finishes synchronously. */
  readonly held: boolean;
}

type Step =
  /** Opens an import: on the given client, or on one that has not imported yet. */
  | { readonly t: "import"; readonly client: Client | "next" }
  /** Ends a client: the given one, or the last importer. */
  | { readonly t: "end"; readonly client: Client | "importer" }
  | { readonly t: "ownerClose" }
  /** Aborts the last import that opened. */
  | { readonly t: "abortImport" }
  /** The owner accepts a connection whose hello it reads only at the next `greet`. */
  | { readonly t: "accept" }
  | { readonly t: "greet" }
  /** Cancels the client's newest statement. */
  | { readonly t: "cancel"; readonly client: Client }
  /** `SELECT 1` in a session: its answer is checked against the session's state. */
  | { readonly t: "probe"; readonly client: Client; readonly session: 1 | 2 }
  | { readonly t: "commit"; readonly client: Client }
  /** Releases every hold. */
  | { readonly t: "release" }
  /** The two-import cycle: with `committer`, a new client's commit is held past its commit point
   * (in its log append) and that client ends; then an import on a client that has not imported
   * (one that exported, if any), its client ends, a new client connects and imports, and that
   * client ends too when `endSecond`. */
  | { readonly t: "importCycle"; readonly committer: boolean; readonly endSecond: boolean }
  /** The client reconnects (one that ran a held blocker, for "held"): its old connection is
   * dropped, still draining what it ran. With `thenImport`, it imports on the new connection. */
  | { readonly t: "reconnect"; readonly client: Client | "held"; readonly thenImport: boolean }
  /** The owner accepts a connection, an import opens on a client that has not imported, its
   * client ends (`end`) or the import is aborted, and only then is the connection's hello read. */
  | { readonly t: "lateHello"; readonly end: boolean };

interface History {
  readonly exports: readonly Client[];
  readonly fail: "none" | "before" | "after";
  readonly blockers: readonly Blocker[];
  readonly steps: readonly Step[];
}

const client = fc.constantFrom<Client>(0, 1, 2);
const history: fc.Arbitrary<History> = fc.record({
  exports: fc.subarray([...CLIENTS]),
  fail: fc.constantFrom("none" as const, "before" as const, "after" as const),
  blockers: fc.array(
    fc.record({
      kind: fc.constantFrom(
        "recent" as const,
        "recent" as const,
        "wide" as const,
        "wide" as const,
        "stored" as const,
        "small" as const,
        "small" as const,
        "commit" as const,
        "commit" as const,
        "copy" as const,
        "triggerCopy" as const,
        "txCopy" as const,
      ),
      client,
      held: fc.boolean(),
    }),
    { minLength: 1, maxLength: 3 },
  ),
  steps: fc.array(
    fc.oneof(
      {
        weight: 4,
        arbitrary: fc.record({
          t: fc.constant("import" as const),
          client: fc.constantFrom<Client | "next">(0, 1, 2, "next", "next"),
        }),
      },
      {
        weight: 4,
        arbitrary: fc.record({
          t: fc.constant("end" as const),
          client: fc.constantFrom<Client | "importer">(0, 1, 2, "importer", "importer"),
        }),
      },
      { weight: 3, arbitrary: fc.constant({ t: "release" as const }) },
      { weight: 2, arbitrary: fc.constant({ t: "ownerClose" as const }) },
      { weight: 1, arbitrary: fc.constant({ t: "abortImport" as const }) },
      { weight: 3, arbitrary: fc.constant({ t: "accept" as const }) },
      { weight: 1, arbitrary: fc.constant({ t: "greet" as const }) },
      { weight: 1, arbitrary: fc.record({ t: fc.constant("cancel" as const), client }) },
      {
        weight: 2,
        arbitrary: fc.record({
          t: fc.constant("probe" as const),
          client,
          session: fc.constantFrom<1 | 2>(1, 2),
        }),
      },
      { weight: 1, arbitrary: fc.record({ t: fc.constant("commit" as const), client }) },
      {
        weight: 6,
        arbitrary: fc.record({
          t: fc.constant("importCycle" as const),
          committer: fc.constantFrom(true, true, true, false),
          endSecond: fc.constantFrom(true, true, true, false),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({
          t: fc.constant("reconnect" as const),
          client: fc.constantFrom<Client | "held">(0, 1, 2, "held", "held", "held"),
          thenImport: fc.constantFrom(true, true, false),
        }),
      },
      {
        weight: 3,
        arbitrary: fc.record({ t: fc.constant("lateHello" as const), end: fc.boolean() }),
      },
    ),
    { minLength: 1, maxLength: 10 },
  ),
});

/** A request a client made, and its answer once it has one. */
interface Request {
  readonly label: string;
  /** The client and session it ran in, for the transaction law (0: no session). */
  readonly client: number;
  readonly session: number;
  readonly promise: Promise<unknown>;
  answer?: { readonly ok: true } | { readonly ok: false; readonly error: unknown };
  /** Still pending when its client reconnected: the client resent it on the new connection. */
  resent?: boolean;
}

/** The reason a `cancel` step gives: a caller's own reason, which its request answers with. */
const CANCELLED = Object.assign(new Error("cancelled by its caller"), { code: "TEST_CANCELLED" });

/** An error's code, or its name when it has none. */
const codeOf = (error: unknown): string =>
  typeof (error as { code?: unknown } | null)?.code === "string"
    ? (error as { code: string }).code
    : error instanceof Error
      ? error.name
      : typeof error;

/** Answers that mean the statement never reached its session, or that the session is gone (its
 * connection ended, was refused, or was ended by the owner): the transaction law stops there. */
const SESSION_GONE = new Set([
  "MINNOW_CLIENT_CLOSED",
  "MINNOW_OWNER_UNREACHABLE",
  "MINNOW_CONNECTION_REFUSED",
  "MINNOW_SESSION_LOST",
  "MINNOW_SNAPSHOT_HANDLE",
  "MINNOW_DATABASE_REPLACED",
  "MINNOW_SUPERSEDED",
  "MINNOW_OUTCOME_UNKNOWN",
  // Cancelled by its caller: it may never have reached its session, so the law stops there too
  // (a cancel that reached a running statement aborts its block as in PostgreSQL, 57014 then
  // 25P02; pinned by the #93 round 6 review's probe, not checked here).
  "TEST_CANCELLED",
]);

/** Runs one history and checks the law. */
async function run(
  h0: History,
  reach: ReturnType<typeof createReach<(typeof OWNER_CLOSE_REACH)[number]>>,
): Promise<void> {
  currentHistory++;
  held.clear();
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
  const stream = new Hold(),
    load = new Hold(),
    append = new Hold();
  const holds = [stream, load, append];
  const holding = () => holds.some((hold) => hold.holding);
  /** Clients that ran a held blocker, and clients that ran a commit blocker. */
  const heldClients = new Set<number>();
  const commitClients: number[] = [];
  let device: "ok" | "lost" = "ok";
  // Read through calls: a history's awaits change both, which flow narrowing does not see.
  const deviceState = () => device;
  const appendReached = () => append.reached;
  const imports: Array<{ holdings: Record<string, number>; holding: boolean }> = [];
  const snapshots: OwnerSnapshotOperations = {
    governor: h.governor,
    exportMinimumBytes: 0,
    async export(sink) {
      await sink.write(new Uint8Array(16));
    },
    importGrants: [],
    async import(source) {
      imports.push({ holdings: queryHoldings(), holding: holding() });
      reach.reach("an import admitted");
      for await (const chunk of source) void chunk;
    },
  };
  const valueParts = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "valueParts")
    ?.value as (this: ChunkReader, row: number) => AsyncGenerator<Uint8Array>;
  vi.spyOn(ChunkReader.prototype, "valueParts").mockImplementation(async function* (
    this: ChunkReader,
    row: number,
  ) {
    for await (const part of valueParts.call(this, row)) {
      yield part;
      await stream.pass();
    }
  });
  const loadValues = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "loadValues")
    ?.value as (this: ChunkReader, from: number, to: number) => unknown;
  vi.spyOn(ChunkReader.prototype, "loadValues").mockImplementation(function (
    this: ChunkReader,
    from: number,
    to: number,
  ) {
    const result = loadValues.call(this, from, to) as Promise<void> | void;
    if (!(result instanceof Promise) || !load.armed || load.reached) return result;
    return result.then(() => load.pass());
  });
  const appendLog = Object.getOwnPropertyDescriptor(FileStoreSession.prototype, "appendLog")
    ?.value as (this: FileStoreSession, ...args: unknown[]) => Promise<unknown>;
  vi.spyOn(FileStoreSession.prototype, "appendLog").mockImplementation(async function (
    this: FileStoreSession,
    ...args: unknown[]
  ) {
    if (device === "lost") throw new Error("the device is gone");
    await append.pass();
    return appendLog.apply(this, args);
  } as never);

  const server = new OwnerServer(engine, { ownerId: "test", epoch: 1, build: "test", snapshots });
  const ports: MessagePort[] = [];
  /** Accepted connections' ports: the test closes them only once the history is over, so a client
   * that connects after the owner began closing is answered by the owner, not by a closed port. */
  const late: MessagePort[] = [];
  const clients: ProtocolClient[] = [];
  const ended = new Set<number>();
  const requests: Request[] = [];
  const record = (label: string, client: number, session: number, promise: Promise<unknown>) => {
    const request: Request = { label, client, session, promise };
    promise.then(
      () => {
        request.answer = { ok: true };
      },
      (error: unknown) => {
        request.answer = { ok: false, error };
      },
    );
    requests.push(request);
    return promise;
  };
  const clientAt = (c: number): ProtocolClient => {
    const at = clients[c];
    if (at === undefined) throw new Error(`no client ${String(c)}`);
    return at;
  };
  const controllers = new Map<number, AbortController>();
  /** A statement on `c`, cancellable by a `cancel` step. */
  const statement = (c: number, sql: string, session: number, label: string) => {
    const controller = new AbortController();
    controllers.set(c, controller);
    return record(
      label,
      c,
      session,
      clientAt(c).query(sql, [], {
        ...(session === 0 ? {} : { session }),
        signal: controller.signal,
      }),
    );
  };
  const admin = (c: number, op: string, args: string[] = []) =>
    record(
      op,
      c,
      0,
      clientAt(c).send({ t: "admin", op: op as "snapshotImportOpen", args }).promise,
    );

  let close: Promise<void> | null = null,
    usedAtClose: number | null = null;
  const closeOwner = (): Promise<void> => {
    const closing = (async () => {
      for (const c of clients) c.close();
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
  const releaseAll = () => {
    for (const hold of holds) hold.release();
  };
  try {
    for (const c of CLIENTS) {
      const protocol = new ProtocolClient();
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      await protocol.connect(port2);
      clients[c] = protocol;
    }
    const [c0, c1] = clients as [ProtocolClient, ProtocolClient];
    await c0.query("CREATE TABLE t (k int, v text)");
    await c0.query("CREATE TABLE m (k int)");
    await c0.query("CREATE TABLE u (k int, v text)");
    await c0.query("CREATE TABLE ut (k int, v text)");
    await c0.query("CREATE TABLE log (k int)");
    // A table with a trigger: an INSERT into it runs as a native command (owner/native-input.ts).
    await c0.query(
      "CREATE TRIGGER keep AFTER INSERT ON ut BEGIN INSERT INTO log VALUES (NEW.k); END",
    );
    const table = h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    // Written by the write API (SQL text is capped at 1 MiB). The second row starts the next
    // memtable, so the value's is full and the quiesce below flushes it.
    for (const [k, v] of [
      [1, "x".repeat(1 << 20)],
      [2, "y"],
    ] as const)
      await autocommit(h.path, (s) => s.table(table.id).insert(batch(ints([k]), texts([v])), null));
    for (const c of [c0, c1]) {
      await c.begin(1, true);
      await c.query("SELECT k FROM t", [], { session: 1 });
    }
    publish();
    await h.path.quiesce();
    await c0.query("INSERT INTO m VALUES (1), (2)");
    for (const c of [c0, c1]) {
      await c.begin(2, true);
      await c.query("SELECT k FROM m", [], { session: 2 });
    }

    for (const c of h0.exports) {
      const { value: id } = await clientAt(c).send({
        t: "admin",
        op: "snapshotExportOpen",
        args: [],
      }).promise;
      if (typeof id !== "string") throw new TypeError("An export handle is a string");
      for (;;) {
        const { value } = await clientAt(c).send({
          t: "admin",
          op: "snapshotExportRead",
          args: [id],
        }).promise;
        if (value === null) break;
      }
      await clientAt(c).send({
        t: "admin",
        op: "snapshotExportClose",
        args: [id],
      }).promise;
    }
    let commits = 10;
    const fail = async () => {
      device = "lost";
      // The next commit fails the write path; every later durability wait rejects. Behind a held
      // writer (a held copy or read-write transaction) it fails only once that is released.
      await within(
        statement(2, `INSERT INTO m VALUES (${String(commits++)})`, 0, "failed commit"),
        250,
      );
    };
    if (h0.fail === "before") await fail();
    for (const blocker of h0.blockers) {
      const c = blocker.client;
      const kind = blocker.kind;
      // Client 2 has no read-only session: its session reads run as autocommit reads.
      const session = kind === "txCopy" ? 3 : c === 2 ? 0 : kind === "small" ? 2 : 1;
      const hold =
        kind === "commit" ? append : kind === "recent" || kind === "wide" ? stream : load;
      if (blocker.held && kind !== "small") {
        hold.armed = true;
        heldClients.add(c);
      }
      if (kind === "commit") commitClients.push(c);
      const sql =
        kind === "commit"
          ? `INSERT INTO m VALUES (${String(commits++)})`
          : kind === "small"
            ? "SELECT k FROM m"
            : kind === "wide"
              ? "SELECT v FROM t CROSS JOIN generate_series(1, 8) AS g"
              : kind === "stored"
                ? "SELECT v FROM t WHERE k = 1"
                : kind === "copy" || kind === "txCopy"
                  ? "INSERT INTO u SELECT k, v FROM t"
                  : kind === "triggerCopy"
                    ? "INSERT INTO ut SELECT k, v FROM t"
                    : "SELECT v FROM t";
      const inSession =
        kind === "stored" || kind === "commit" || kind === "copy" || kind === "triggerCopy"
          ? 0
          : session;
      if (kind === "txCopy") void record("begin", c, 3, clientAt(c).begin(3, false));
      void statement(c, sql, inSession, kind);
      // Queued behind it in its session: answers 25P02 if the statement failed.
      if (inSession !== 0) void statement(c, "SELECT 1", inSession, "after " + kind);
      // The read-write transaction ends, so it gives the writer turn back.
      if (kind === "txCopy")
        void record("end", c, 3, clientAt(c).query("ROLLBACK", [], { session: 3 }));
      await turns(32);
    }
    if (holding()) reach.reach("a read or commit held");
    if (h0.fail === "after") {
      if (holding()) reach.reach("the write path failed while a read or commit was held");
      await fail();
    }

    let importer: number | null = null;
    const importers: number[] = [];
    const opened: Array<{ client: number; id: string }> = [];
    /** Accepted connections not greeted yet, and how many imports had opened when accepted. */
    const accepted: Array<{ client: ProtocolClient; port: MessagePort; importsBefore: number }> =
      [];
    /** Positions in `importers` of the imports an `abortImport` or `lateHello` aborted. */
    const aborted = new Set<number>();
    /** Clients whose connection was accepted before an import began and greeted only once that
     * import's client had ended or it was aborted: its hello was read after the import's
     * reservation and end (#93 round 6 review, P1). */
    const lateGreeted = new Set<number>();
    const greeted = (next: { importsBefore: number }, index: number) => {
      if (importers.length > 0) reach.reach("a connection greeted after an import began");
      if (importers.some((k, i) => i >= next.importsBefore && (ended.has(k) || aborted.has(i))))
        lateGreeted.add(index);
    };
    /** Clients whose dropped connection (a reconnect) still ran a held statement. */
    const droppedHolding = new Set<number>();
    const openImport = (c: number) => {
      if (holding()) reach.reach("an import opened while a read or commit was held");
      if (h0.exports.includes(c as Client)) reach.reach("an import on a client that exported");
      if (importers.some((k) => ended.has(k) && k !== c))
        reach.reach("an import opened after an earlier importer's client ended");
      if (droppedHolding.has(c) && holding())
        reach.reach("an import on a client whose dropped connection still ran a held statement");
      importer = c;
      importers.push(c);
      void admin(c, "snapshotImportOpen").then(
        (result) => {
          const id = (result as { value?: unknown }).value;
          if (typeof id === "string") opened.push({ client: c, id });
        },
        () => undefined,
      );
    };
    /** A new client, connected now; null when its connection did not answer in time. */
    const connectNew = async (): Promise<number | null> => {
      const protocol = new ProtocolClient();
      const { port1, port2 } = new MessageChannel();
      ports.push(port1, port2);
      server.accept(port1);
      const index = clients.length;
      clients.push(protocol);
      const connected = record("connect", index, 0, protocol.connect(port2));
      return (await within(connected, DEADLINE_MS)) ? index : null;
    };
    const endClient = (c: number) => {
      if (importers.includes(c) && holding())
        reach.reach("an importer's client ended while it waited");
      ended.add(c);
      clients[c]?.close();
    };
    for (const step of h0.steps) {
      switch (step.t) {
        case "import":
          openImport(
            step.client === "next"
              ? (CLIENTS.find((k) => !importers.includes(k) && !ended.has(k)) ?? 0)
              : step.client,
          );
          break;
        case "end": {
          const c = step.client === "importer" ? importer : step.client;
          if (c !== null) endClient(c);
          break;
        }
        case "importCycle": {
          if (close !== null) break;
          if (step.committer && !appendReached() && deviceState() === "ok") {
            append.armed = true;
            const w = await connectNew();
            if (w === null) break;
            commitClients.push(w);
            void statement(w, `INSERT INTO m VALUES (${String(commits++)})`, 0, "commit");
            for (let i = 0; i < 64 && !appendReached(); i++) await turns(1);
            endClient(w);
            await turns(32);
          }
          const free = (k: Client) => !importers.includes(k) && !ended.has(k);
          const first =
            CLIENTS.find((k) => free(k) && h0.exports.includes(k)) ?? CLIENTS.find(free);
          if (first === undefined) break;
          openImport(first);
          await turns(32);
          endClient(first);
          await turns(32);
          // The first import's end resets every other greeted connection: the second import is
          // a new client's, connected after it.
          const second = await connectNew();
          if (second === null) break;
          if (holding() && h0.exports.includes(first))
            reach.reach("a second import while an ended importer that exported waited");
          openImport(second);
          await turns(32);
          if (step.endSecond) {
            if (
              append.holding &&
              commitClients.some((k) => ended.has(k)) &&
              h0.exports.includes(first)
            )
              reach.reach("both importers' clients ended behind a commit whose client ended");
            endClient(second);
          }
          break;
        }
        case "lateHello": {
          const c = CLIENTS.find((k) => !importers.includes(k) && !ended.has(k));
          if (c === undefined || close !== null) break;
          const hello = new ProtocolClient();
          const { port1, port2 } = new MessageChannel();
          late.push(port1, port2);
          server.accept(port1);
          const before = importers.length;
          openImport(c);
          await turns(32);
          const own = opened.find((o) => o.client === c);
          if (step.end || own === undefined) endClient(c);
          else {
            aborted.add(before);
            void admin(c, "snapshotImportAbort", [own.id]);
          }
          await turns(32);
          const index = clients.length;
          greeted({ importsBefore: before }, index);
          clients.push(hello);
          void record(
            "connect, then SELECT 1",
            index,
            0,
            hello.connect(port2).then(() => hello.query("SELECT 1")),
          );
          break;
        }
        case "reconnect": {
          const c =
            step.client === "held" ? [...heldClients].find((k) => !ended.has(k)) : step.client;
          if (c === undefined || ended.has(c) || close !== null) break;
          if (holding() && heldClients.has(c)) droppedHolding.add(c);
          for (const r of requests) if (r.client === c && r.answer === undefined) r.resent = true;
          const { port1, port2 } = new MessageChannel();
          ports.push(port1, port2);
          server.accept(port1);
          const reconnected = record("reconnect", c, 0, clientAt(c).reconnect(port2));
          if (step.thenImport && (await within(reconnected, DEADLINE_MS))) openImport(c);
          break;
        }
        case "ownerClose":
          if (close === null) {
            if (holding()) reach.reach("the owner closed while a read or commit was held");
            if (importers.length > 0) reach.reach("the owner closed during an import");
            close = closeOwner();
          }
          break;
        case "abortImport": {
          const last = opened.at(-1);
          if (last === undefined) break;
          aborted.add(importers.lastIndexOf(last.client));
          void admin(last.client, "snapshotImportAbort", [last.id]);
          break;
        }
        case "accept": {
          const protocol = new ProtocolClient();
          const { port1, port2 } = new MessageChannel();
          late.push(port1, port2);
          server.accept(port1);
          accepted.push({ client: protocol, port: port2, importsBefore: importers.length });
          break;
        }
        case "greet": {
          const next = accepted.shift();
          if (next === undefined) break;
          const index = clients.length;
          greeted(next, index);
          clients.push(next.client);
          void record(
            "connect, then SELECT 1",
            index,
            0,
            next.client.connect(next.port).then(() => next.client.query("SELECT 1")),
          );
          break;
        }
        case "cancel":
          controllers.get(step.client)?.abort(CANCELLED);
          break;
        case "probe":
          if (step.client !== 2) void statement(step.client, "SELECT 1", step.session, "probe");
          break;
        case "commit":
          void statement(step.client, `INSERT INTO m VALUES (${String(commits++)})`, 0, "commit");
          break;
        case "release":
          releaseAll();
          break;
      }
      await turns(32);
    }
    releaseAll();
    // Connections accepted and not greeted yet are greeted now.
    for (const next of accepted) {
      greeted(next, clients.length);
      clients.push(next.client);
      void record(
        "connect, then SELECT 1",
        clients.length - 1,
        0,
        next.client.connect(next.port).then(() => next.client.query("SELECT 1")),
      );
    }

    // Every request answers within the deadline, typed.
    const settled = await Promise.all(requests.map((r) => within(r.promise, DEADLINE_MS)));
    const unanswered = requests
      .filter((_, i) => settled[i] !== true)
      .map((r) => `${String(r.client)}:${r.label}`);
    expect(unanswered, "requests with no answer within the deadline").toEqual([]);
    const untyped = requests
      .filter(
        (r) =>
          r.answer?.ok === false &&
          typeof (r.answer.error as { code?: unknown } | null)?.code !== "string",
      )
      .map(
        (r) =>
          `${String(r.client)}:${r.label}: ${String(r.answer?.ok === false ? r.answer.error : "")}`,
      );
    expect(untyped, "requests answered with an untyped error").toEqual([]);
    // Nothing was replaced.
    const replaced = requests
      .filter(
        (r) => r.answer?.ok === false && codeOf(r.answer.error) === "MINNOW_DATABASE_REPLACED",
      )
      .map((r) => `${String(r.client)}:${r.label}`);
    expect(replaced, "told the database was replaced (nothing was)").toEqual([]);
    // No statement answers 57014 (the query was cancelled): a caller's cancellation answers with
    // the caller's reason or `CancelledError`, the owner's close or a replacement with
    // `SessionLostError`, and a statement whose result failed with the error that failed it (the
    // rest of its result is cancelled by the owner as a consequence, not by anyone's request).
    // One exemption, RESEND_AFTER_LOST_RUN_ANSWERS_57014 (filed; fixed in #91, not merged): an
    // autocommit write its client resent after a reconnect, whose old connection's end aborted it
    // before its commit point, answers the ledger's recorded failure (`RecordedFailureError`
    // with the run's own 57014). Nothing else is exempt.
    const cancelled = requests
      .filter(
        (r) =>
          !(
            r.resent === true &&
            ["commit", "failed commit", "copy", "triggerCopy"].includes(r.label) &&
            r.answer?.ok === false &&
            (r.answer.error as Error).name === "RecordedFailureError"
          ) &&
          r.answer?.ok === false &&
          codeOf(r.answer.error) === "MINNOW_QUERY_CANCELLED",
      )
      .map((r) => `${String(r.client)}:${r.label}`);
    expect(cancelled, "answered 57014 although nobody cancelled it").toEqual([]);
    if (
      requests.some(
        (r) =>
          r.label === "wide" &&
          r.answer?.ok === false &&
          codeOf(r.answer.error) === "MINNOW_WRITE_PATH_FAILED",
      )
    )
      reach.reach("a result beyond its window failed with the write path");
    // An error inside a transaction aborts it: every later statement of the session answers 25P02
    // until the session is gone.
    for (const c of CLIENTS)
      for (const session of [1, 2, 3]) {
        let state: "open" | "aborted" | "gone" = "open";
        for (const r of requests) {
          if (r.client !== c || r.session !== session || r.answer === undefined || state === "gone")
            continue;
          const code = r.answer.ok ? "ok" : codeOf(r.answer.error);
          // A transaction that never began, or that ROLLBACK ended: its session's law ends.
          if (SESSION_GONE.has(code) || r.label === "end" || (r.label === "begin" && !r.answer.ok))
            state = "gone";
          else if (state === "aborted") {
            expect(
              code,
              `client ${String(c)} session ${String(session)}: ${r.label} after an error`,
            ).toBe("MINNOW_IN_FAILED_TRANSACTION");
            reach.reach("a statement after an error in its transaction answered 25P02");
          } else if (!r.answer.ok) {
            state = "aborted";
            if (code === "MINNOW_WRITE_PATH_FAILED")
              reach.reach("a read in a transaction failed with the write path");
            // Its run had finished (memtable rows, read at once): only its result failed.
            if (code === "MINNOW_WRITE_PATH_FAILED" && r.label === "small")
              reach.reach("a read that had finished failed with the write path");
          }
        }
      }
    // An import is admitted only once nothing it replaces is still read or committed.
    expect(imports, "imports admitted while a read or commit was in flight").toEqual(
      imports.map(() => ({ holdings: {}, holding: false })),
    );
    // The database serves its remaining clients again (#93 round 6 review, P1: a typed answer
    // alone does not satisfy this; a late client answered SessionLostError for everything). With
    // no owner close and the device intact: every import still open is aborted, then every client
    // the history did not end answers SELECT 1. A client a replacement's end reset (unreachable)
    // reconnects once and must then be served. A new client is served and a new import admitted.
    if (close === null && deviceState() === "ok") {
      for (const o of opened)
        if (!ended.has(o.client))
          await within(admin(o.client, "snapshotImportAbort", [o.id]), DEADLINE_MS);
      await turns(32);
      /** SELECT 1's answer within the deadline: "ok", the error's code, or "no answer". */
      const serve = (c: ProtocolClient): Promise<string> =>
        Promise.race([
          c.query("SELECT 1").then(
            () => "ok",
            (error: unknown) => codeOf(error),
          ),
          new Promise<string>((resolve) => setTimeout(() => resolve("no answer"), DEADLINE_MS)),
        ]);
      const dead: string[] = [];
      for (let c = 0; c < clients.length; c++) {
        if (ended.has(c)) continue;
        let answer = await serve(clientAt(c));
        if (answer === "MINNOW_OWNER_UNREACHABLE" || answer === "MINNOW_CONNECTION_REFUSED") {
          const { port1, port2 } = new MessageChannel();
          ports.push(port1, port2);
          server.accept(port1);
          await within(clientAt(c).reconnect(port2), DEADLINE_MS);
          answer = await serve(clientAt(c));
        }
        if (answer !== "ok") dead.push(`${String(c)}: ${answer}`);
        else if (lateGreeted.has(c))
          reach.reach(
            "a connection accepted before an import began, greeted after it ended, then served",
          );
      }
      const fresh = await connectNew();
      const freshAnswer = fresh === null ? "no connect" : await serve(clientAt(fresh));
      let freshImport = "no connect";
      if (fresh !== null) {
        const opening = admin(fresh, "snapshotImportOpen");
        freshImport = (await within(opening, DEADLINE_MS))
          ? await opening.then(
              async (result) => {
                const id = (result as { value?: unknown }).value;
                await admin(fresh, "snapshotImportAbort", [String(id)]);
                return "ok";
              },
              (error: unknown) => codeOf(error),
            )
          : "no answer";
      }
      expect({ dead, freshAnswer, freshImport }, "the database serves its clients again").toEqual({
        dead: [],
        freshAnswer: "ok",
        freshImport: "ok",
      });
      if (importers.length > 0) reach.reach("every remaining client served again after an import");
    }
    close ??= closeOwner();
    expect(await within(close, DEADLINE_MS), "the owner's close resolved").toBe(true);
    expect(usedAtClose, "held once the owner closed").toBe(0);
    reach.reach("the owner closed at 0 B");
  } finally {
    releaseAll();
    vi.restoreAllMocks();
    // Bounded: a close that hangs here would report the test's timeout, not the failure.
    await within(close ?? closeOwner(), close === null ? DEADLINE_MS : 0);
    for (const port of late) port.close();
  }
}

for (const seed of seedsFor("next-owner-close-generated", [1011, 1027]))
  it(`generated close and replacement histories (seed ${String(seed)})`, async () => {
    const reach = createReach("owner close and replacement", OWNER_CLOSE_REACH, { minimum: 3 });
    await fc.assert(
      fc.asyncProperty(history, async (h0) => {
        reach.beginHistory();
        await run(h0, reach);
      }),
      {
        seed,
        numRuns: Number(process.env.RUNS ?? 80),
        endOnFailure: true,
      },
    );
    reach.assertReached();
  }, 600_000);
