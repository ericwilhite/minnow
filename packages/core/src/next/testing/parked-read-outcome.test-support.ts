/**
 * Parks one read of a cancelled statement, by read kind, and records what its outcome and its
 * memory retirement do while the read stays parked and after it is released
 * (parked-read-outcome.test.ts; #83 round 3 review). The parking is the review's probe machinery
 * (review83-r3: nested-outcome, write-matrix, writing-scan and spill-outcome), typed and shared.
 *
 * Every kind's read is held on a promise only `release` resolves, never on a timer, so a wait
 * bounded in event-loop turns while it is parked can only see what happens without the read.
 *
 * - The owner runs the real executor, wrapped to record the executions it starts once a case is
 *   armed, and sessions wrapped to add the caller's cancellation signal to every run and to watch
 *   each run's `done` and `cleaned`.
 * - Query and reader grants are summed apart from the owner's own (`queryHoldings`): the owner
 *   shares its governor with write state and caches.
 */
// eslint-disable-next-line no-restricted-imports -- tags the reads of one scan across its awaits
import { AsyncLocalStorage } from "node:async_hooks";
import { vi } from "vitest";
import { createLowerer } from "../lower/create.js";
import { chunkReads } from "../exec/scan.js";
import { createExecutor } from "../exec/create.js";
import type { Execution, Executor } from "../exec/executor.js";
import { TableScan } from "../exec/table-scan.js";
import { Governor, type Grant } from "../memory/governor.js";
import { composeEngine } from "../owner/compose.js";
import { ProtocolClient } from "../owner/client.js";
import type { Run, RunContext } from "../owner/engine.js";
import { OwnerServer } from "../owner/server.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillFile, MemorySpillService } from "../spill/memory-spill.js";
import { FileStoreSession } from "../storage/file-store.js";
import { taskClock } from "../task.js";
import { StreamingRangeCursor } from "../write/range-cursor.js";
import {
  autocommit,
  batch,
  Harness,
  ints,
  rowsOf,
  texts,
  type Value,
} from "../write/test-support.js";
import { EVENT_TURNS, parkScanRead, turns } from "./parked-scan-read.test-support.js";

/** Which statements a kind's data is built for. */
type Family = "nested" | "write" | "spill";

interface KindSpec {
  readonly family: Family;
  readonly sql: string;
  /** A live subscription can run it (a read). */
  readonly live: boolean;
  /** It writes: it runs in autocommit or in an explicit transaction, and its data is checked. */
  readonly write: boolean;
  /** Executions running when the read parks: 0 where the read is outside an executor. */
  readonly executions: 0 | 1;
}

const NESTED_POINT =
  "INSERT INTO t(id,k) VALUES (2,'new') ON CONFLICT(id) DO UPDATE SET k=excluded.k";

/**
 * The parked reads. The nested family's names are the review's (nested-outcome.test.ts).
 *
 * - `selection`: the plan's own scan, at a chunk open on a flushed table.
 * - `backend`: the same scan's physical read (`FileStoreSession.readDataInto`).
 * - `payload`, `payloadBackend`: a late fetch's payload read after a top-N sort, at a chunk open
 *   or at the backend.
 * - `cursorSizing`, `cursorExecution`: a primary-key range cursor while the plan sizes its
 *   window, and while it executes.
 * - `index`: an indexed row read; `point`: an ON CONFLICT point fetch; `dictionary`: a
 *   dictionary probe over resident text; `fts`: a full-text plan scan.
 * - `prefix`, `command`: a DELETE's cascade prefix image and an UPDATE's command check, both read
 *   outside an executor.
 * - `insertSelect` … `insertConflict`: a write's source scan, at its memtable yield;
 *   `createIndex`: an index backfill's chunk open.
 * - `sortSpill`, `joinSpill`, `aggregateSpill`: an operator's first spill-file read.
 */
export const PARKED_READ_KINDS = {
  selection: { family: "nested", sql: "SELECT k FROM t", live: true, write: false, executions: 1 },
  backend: { family: "nested", sql: "SELECT k FROM t", live: true, write: false, executions: 1 },
  payload: {
    family: "nested",
    sql: "SELECT * FROM wide ORDER BY c0,c1 LIMIT 5",
    live: true,
    write: false,
    executions: 1,
  },
  payloadBackend: {
    family: "nested",
    sql: "SELECT * FROM wide ORDER BY c0,c1 LIMIT 5",
    live: true,
    write: false,
    executions: 1,
  },
  cursorSizing: {
    family: "nested",
    sql: "SELECT k FROM t WHERE id>=10 AND id<13",
    live: true,
    write: false,
    executions: 1,
  },
  cursorExecution: {
    family: "nested",
    sql: "SELECT k FROM t WHERE id>=10 AND id<13",
    live: true,
    write: false,
    executions: 1,
  },
  index: {
    family: "nested",
    sql: "SELECT k FROM t WHERE id=2",
    live: true,
    write: false,
    executions: 1,
  },
  point: { family: "nested", sql: NESTED_POINT, live: false, write: true, executions: 1 },
  dictionary: {
    family: "nested",
    sql: "SELECT k,COUNT(*) FROM t GROUP BY k",
    live: true,
    write: false,
    executions: 1,
  },
  fts: {
    family: "nested",
    sql: "SELECT id,BM25(k) AGAINST 'word' FROM t",
    live: true,
    write: false,
    executions: 1,
  },
  prefix: {
    family: "nested",
    sql: "DELETE FROM t WHERE id=2",
    live: false,
    write: true,
    executions: 0,
  },
  command: {
    family: "nested",
    sql: "UPDATE t SET id=200 WHERE id=2",
    live: false,
    write: true,
    executions: 0,
  },
  insertSelect: {
    family: "write",
    sql: "INSERT INTO dst SELECT id+10,v FROM src",
    live: false,
    write: true,
    executions: 1,
  },
  updateFrom: {
    family: "write",
    sql: "UPDATE dst SET v=src.v FROM src WHERE dst.id=src.id",
    live: false,
    write: true,
    executions: 1,
  },
  deleteIn: {
    family: "write",
    sql: "DELETE FROM dst WHERE id IN (SELECT id FROM src)",
    live: false,
    write: true,
    executions: 1,
  },
  insertConflict: {
    family: "write",
    sql: "INSERT INTO dst SELECT id,v FROM src ON CONFLICT(id) DO UPDATE SET v=excluded.v",
    live: false,
    write: true,
    executions: 1,
  },
  createIndex: {
    family: "write",
    sql: "CREATE INDEX ix_src ON src(id)",
    live: false,
    write: true,
    executions: 0,
  },
  sortSpill: {
    family: "spill",
    sql: "SELECT v,id FROM t ORDER BY v,id",
    live: true,
    write: false,
    executions: 1,
  },
  joinSpill: {
    family: "spill",
    sql: "SELECT a.v,b.v FROM t a JOIN t b ON a.id=b.id",
    live: true,
    write: false,
    executions: 1,
  },
  aggregateSpill: {
    family: "spill",
    sql: "SELECT v,count(*) FROM t GROUP BY v",
    live: true,
    write: false,
    executions: 1,
  },
} as const satisfies Record<string, KindSpec>;

export type ParkedReadKind = keyof typeof PARKED_READ_KINDS;

export const PARKED_READ_KIND_NAMES = Object.keys(PARKED_READ_KINDS) as ParkedReadKind[];

export function kindSpec(kind: ParkedReadKind): KindSpec {
  return PARKED_READ_KINDS[kind];
}

export interface ParkedReadCase {
  readonly kind: ParkedReadKind;
  readonly consumer: "ordinary" | "live";
  /** A write runs inside BEGIN; the owner's close rolls it back. */
  readonly transaction: boolean;
  /** The caller's abort reason: a unique Error, or the primitive 17. */
  readonly reason: "error" | "primitive";
}

export type Settlement = "pending" | "resolved" | "rejected";

export interface ParkedReadObservation {
  /** The kind's read parked before the statement finished. */
  readonly parked: boolean;
  /** Recorded executions running when the read parked. */
  readonly executions: number;
  /** Their `executed` rejections that came while the read was parked. */
  readonly executedWhileParked: number;
  /** The causes of every `executed` rejection, in order. */
  readonly executedCauses: readonly unknown[];
  /** The statement's run outcome (`Run.done`) while parked; null when no run was watched. */
  readonly doneWhileParked: Settlement | null;
  /** The ordinary client's request promise while parked; null for a live consumer. */
  readonly clientWhileParked: Settlement | null;
  /** Each watched run's `done` rejection after release (undefined for one that resolved). */
  readonly doneErrors: readonly unknown[];
  /** Watched runs. */
  readonly runs: number;
  /** `settled()` and `Run.cleaned` settlements, and whether the owner's close resolved, while
   * the read was parked. */
  readonly earlySettled: number;
  readonly earlyCleaned: number;
  readonly earlyClosed: boolean;
  /** Query/reader grant bytes held when each execution's `settled()` resolved. */
  readonly atSettled: readonly number[];
  /** Query/reader grant bytes held when each watched run's `cleaned` resolved. */
  readonly atCleaned: readonly number[];
  /** The owner governor's `usedBytes` when its close resolved. */
  readonly atClose: number | null;
  /** The written tables after the owner reopened (writes only). */
  readonly data: unknown;
}

/** Native query grants on a shared owner governor: `query#…` labels and the reader grants. */
function queryHoldings(governor: Governor): () => number {
  const grants = new Set<Grant>();
  const keep = <T extends Grant | null>(grant: T): T => {
    if (
      grant !== null &&
      (grant.label.startsWith("query#") || grant.label === "domains" || grant.label === "reader")
    )
      grants.add(grant);
    return grant;
  };
  const tryAdmit = governor.tryAdmit.bind(governor);
  const admit = governor.admit.bind(governor);
  const admitGroup = governor.admitGroup.bind(governor);
  const carve = governor.carve.bind(governor);
  vi.spyOn(governor, "tryAdmit").mockImplementation((options) => keep(tryAdmit(options)));
  vi.spyOn(governor, "carve").mockImplementation((source, label, spillable, bytes) =>
    keep(carve(source, label, spillable, bytes)),
  );
  vi.spyOn(governor, "admit").mockImplementation((options) =>
    admit(options).then((grant) => keep(grant)),
  );
  vi.spyOn(governor, "admitGroup").mockImplementation((options) =>
    admitGroup(options).then((parts) => {
      for (const part of parts) keep(part);
      return parts;
    }),
  );
  return () => {
    let held = 0;
    for (const grant of grants) held += grant.held;
    return held;
  };
}

interface Deferred {
  readonly promise: Promise<void>;
  readonly resolve: () => void;
}

function deferred(): Deferred {
  let resolve: () => void = () => undefined;
  const promise = new Promise<void>((settle) => {
    resolve = settle;
  });
  return { promise, resolve };
}

function stackHas(module: string): boolean {
  return (new Error().stack ?? "").includes(`/${module}.`);
}

/** Waits up to `ms` of wall time, a turn at a time, for `check` (setup work, not a law). */
async function within(ms: number, check: () => boolean): Promise<void> {
  const deadline = Date.now() + ms;
  while (!check() && Date.now() < deadline)
    await new Promise<void>((resolve) => setTimeout(resolve, 1));
}

/** Up to `EVENT_TURNS` event-loop turns for `check`: a bound on a hang, never an ordering. */
async function forTurns(check: () => boolean): Promise<void> {
  for (let i = 0; i < EVENT_TURNS && !check(); i++) await turns(1);
}

/** One native owner and a connected client: live-runtime.test-support's `setup`, with the
 * executor passed in. */
async function openOwner(cap: number | undefined, executor: Executor) {
  const h = new Harness("strict", "memory");
  if (cap !== undefined) Object.defineProperty(h, "governor", { value: new Governor(cap) });
  await h.open();
  const engine = composeEngine({
    planner: createLowerer(),
    writePath: h.path,
    governor: h.governor,
    spill: new MemorySpillService(),
    reads: chunkReads,
    executor,
  });
  const server = new OwnerServer(engine, { ownerId: "parked-read", epoch: 1, build: "test" });
  const client = new ProtocolClient();
  const { port1, port2 } = new MessageChannel();
  server.accept(port1);
  await client.connect(port2);
  return {
    h,
    client,
    engine,
    async close() {
      client.close();
      const stop = server.quiesce("closing");
      await stop.drained;
      stop.finish();
      port1.close();
      port2.close();
      await engine.close();
      await h.close();
    },
  };
}

type Owner = Awaited<ReturnType<typeof openOwner>>;

const FIELDS = Array.from({ length: 24 }, (_, i) => `c${String(i)}`);

async function fillNested(owner: Owner, kind: ParkedReadKind): Promise<void> {
  const q = (sql: string) => owner.client.query(sql);
  await q(
    `CREATE TABLE t(id INT PRIMARY KEY,k TEXT,v INT,${FIELDS.map((c) => `${c} INT`).join(",")})`,
  );
  await q(
    `INSERT INTO t SELECT g,'word',g,${FIELDS.map(() => "g").join(",")} FROM generate_series(1,64) g`,
  );
  if (kind === "payload" || kind === "payloadBackend") {
    await q(`CREATE TABLE wide(id INT PRIMARY KEY,${FIELDS.map((c) => `${c} INT`).join(",")})`);
    const rows = Array.from(
      { length: 64 },
      (_, i) => `(${[i].concat(FIELDS.map((_, j) => (64 - i) * 2 + j)).join(",")})`,
    );
    await q(`INSERT INTO wide VALUES ${rows.join(",")}`);
  }
  if (kind === "command" || kind === "prefix") {
    const action = kind === "command" ? "NOT ENFORCED" : "ON DELETE CASCADE";
    await q(`CREATE TABLE c(id INT PRIMARY KEY,pid INT REFERENCES t(id) ${action})`);
    await q("INSERT INTO c VALUES(101,2)");
    await q("CREATE TABLE audit(v INT)");
    const event = kind === "command" ? "UPDATE" : "DELETE";
    await q(`CREATE TRIGGER trg AFTER ${event} ON t BEGIN INSERT INTO audit VALUES(OLD.id); END`);
  }
  // The dictionary probe reads resident text; every other nested read is of flushed chunks.
  if (kind !== "dictionary") await owner.h.path.recycleLog();
  await owner.h.path.quiesce();
}

async function fillWrite(owner: Owner, kind: ParkedReadKind): Promise<void> {
  const q = (sql: string) => owner.client.query(sql);
  await q("CREATE TABLE src(id INT,v TEXT)");
  await q("CREATE TABLE dst(id INT PRIMARY KEY,v TEXT)");
  await q("INSERT INTO dst VALUES(1,'original')");
  await q("INSERT INTO src VALUES(1,'first'),(2,'second'),(3,'third')");
  // A backfill reads stored chunks; the other writes' source scans read the memtable.
  if (kind === "createIndex") {
    await owner.h.path.recycleLog();
    await owner.h.path.quiesce();
  }
}

async function fillSpill(owner: Owner): Promise<void> {
  await owner.client.query("CREATE TABLE t(id INT,v TEXT)");
  const table = owner.h.path.catalog.tableByName("t");
  if (table === undefined) throw new Error("table t missing");
  for (let i = 0; i < 8192; i += 256) {
    const ids = Array.from({ length: 256 }, (_, k) => 8192 - i - k);
    await autocommit(owner.h.path, (statement) =>
      statement
        .table(table.id)
        .insert(batch(ints(ids), texts(ids.map((k) => `${String(k)}${"x".repeat(1300)}`))), null),
    );
  }
  await owner.h.path.recycleLog();
  await owner.h.path.quiesce();
}

/** The module whose table scan a nested kind parks under. */
function scanModule(kind: ParkedReadKind): string {
  switch (kind) {
    case "dictionary":
      return "agg/dictionary-probe";
    case "index":
      return "exec/index-access";
    case "point":
      return "exec/point-fetch";
    case "prefix":
      return "owner/prefix-images";
    case "command":
      return "owner/command-checks";
    case "payload":
    case "payloadBackend":
      return "exec/late-fetch";
    default:
      // Every plan's own table scan runs through FtsPlan.scan.
      return "exec/fts-plan";
  }
}

/** A range cursor read while the plan sizes its window (not while it executes). */
const SIZING_FRAME = /at (?:async )?(?:read|readWindow) \(.*\/exec\/(?:index-access|key-order)\./u;
const EXECUTION_FRAME =
  /at (?:async )?(?:run|IndexOrderSource\.#next) \(.*\/exec\/(?:index-access|key-order)\./u;

interface Park {
  readonly parked: boolean;
  release(): void;
}

/** Installs the parking for `kind`; restored by `vi.restoreAllMocks` and `release`. */
function park(kind: ParkedReadKind, governor: Governor): Park {
  const gate = deferred();
  let parked = false;
  const hold = async () => {
    parked = true;
    await gate.promise;
  };
  const gated: Park = {
    get parked() {
      return parked;
    },
    release: gate.resolve,
  };
  const family = kindSpec(kind).family;
  if (family === "write") {
    if (kind !== "createIndex") return parkScanRead("selection");
    const open = ChunkReader.open.bind(ChunkReader);
    vi.spyOn(ChunkReader, "open").mockImplementation(async (...args) => {
      const backfill = stackHas("write/rows");
      const reader = await open.apply(ChunkReader, args);
      if (!parked && backfill) await hold();
      return reader;
    });
    return gated;
  }
  if (family === "spill") {
    // Operators get no growth: they spill, then read their spill files back.
    /* eslint-disable @typescript-eslint/unbound-method -- restored by vi.restoreAllMocks */
    const grow = governor.grow;
    const read = MemorySpillFile.prototype.read;
    /* eslint-enable @typescript-eslint/unbound-method */
    vi.spyOn(governor, "grow").mockImplementation(function (this: Governor, grant, bytes) {
      if (/\/(sort|.*[Jj]oin|.*[Aa]gg).*#/u.test(grant.label)) return false;
      return grow.call(this, grant, bytes);
    });
    vi.spyOn(MemorySpillFile.prototype, "read").mockImplementation(async function (
      this: MemorySpillFile,
      ref,
    ) {
      const first = !parked;
      parked = true;
      const bytes = await read.call(this, ref);
      if (first) await gate.promise;
      return bytes;
    });
    return gated;
  }
  // Nested: a table scan under the kind's module runs tagged, so its reads are found across
  // their awaits.
  const inScan = new AsyncLocalStorage<boolean>();
  const module = scanModule(kind);
  /* eslint-disable @typescript-eslint/unbound-method -- restored by vi.restoreAllMocks */
  const next = TableScan.prototype.next;
  const cursorNext = StreamingRangeCursor.prototype.next;
  const readDataInto = FileStoreSession.prototype.readDataInto;
  /* eslint-enable @typescript-eslint/unbound-method */
  vi.spyOn(TableScan.prototype, "next").mockImplementation(function (this: TableScan) {
    return inScan.run(stackHas(module), () => next.call(this));
  });
  const targeted = () => inScan.getStore() === true && !parked;
  if (kind === "cursorSizing" || kind === "cursorExecution") {
    const frame = kind === "cursorSizing" ? SIZING_FRAME : EXECUTION_FRAME;
    vi.spyOn(StreamingRangeCursor.prototype, "next").mockImplementation(async function (
      this: StreamingRangeCursor,
      out,
    ) {
      if (!parked && frame.test(new Error().stack ?? "")) await hold();
      return cursorNext.call(this, out);
    });
  } else if (kind === "backend" || kind === "payloadBackend") {
    vi.spyOn(FileStoreSession.prototype, "readDataInto").mockImplementation(async function (
      this: FileStoreSession,
      offset,
      target,
    ) {
      if (targeted()) await hold();
      return readDataInto.call(this, offset, target);
    });
  } else if (kind === "dictionary") {
    // The resident read finds its task due, and the yield it takes is held.
    const due = taskClock.due.bind(taskClock);
    vi.spyOn(taskClock, "due").mockImplementation((interval) => targeted() || due(interval));
    const immediate = globalThis.setImmediate;
    globalThis.setImmediate = ((callback: () => void, ...args: unknown[]) => {
      if (targeted() && stackHas("write/memory-read")) {
        parked = true;
        void gate.promise.then(() => immediate.apply(globalThis, [callback, ...(args as [])]));
        return undefined as unknown as NodeJS.Immediate;
      }
      return immediate.apply(globalThis, [callback, ...(args as [])]);
    }) as typeof setImmediate;
    return {
      get parked() {
        return parked;
      },
      release() {
        globalThis.setImmediate = immediate;
        gate.resolve();
      },
    };
  } else {
    const open = ChunkReader.open.bind(ChunkReader);
    vi.spyOn(ChunkReader, "open").mockImplementation(async (...args) => {
      const reader = await open.apply(ChunkReader, args);
      if (targeted()) await hold();
      return reader;
    });
  }
  return gated;
}

async function tableRows(owner: Owner, name: string): Promise<Value[][] | null> {
  const pin = owner.h.path.pin();
  try {
    const table = pin.catalog.tableByName(name);
    return table === undefined ? null : await rowsOf(pin, table.id);
  } finally {
    pin.release();
  }
}

/** The written tables after the owner closed, read from a reopened write path. */
async function writtenData(owner: Owner, kind: ParkedReadKind): Promise<unknown> {
  await owner.h.open();
  try {
    if (kindSpec(kind).family === "write") {
      const src = owner.h.path.catalog.tableByName("src");
      return {
        dst: await tableRows(owner, "dst"),
        src: await tableRows(owner, "src"),
        indexes: src?.indexes.map((index) => index.name) ?? null,
      };
    }
    const t = await tableRows(owner, "t");
    return {
      t: t?.map((row) => [row[0], row[1]]).sort((a, b) => Number(a[0]) - Number(b[0])) ?? null,
      c: kind === "point" ? null : await tableRows(owner, "c"),
      audit: kind === "point" ? null : await tableRows(owner, "audit"),
    };
  } finally {
    await owner.h.close();
  }
}

/** What `writtenData` must find: every original row, nothing the cancelled write did. */
export function originalData(kind: ParkedReadKind): unknown {
  if (kindSpec(kind).family === "write")
    return {
      dst: [[1, "original"]],
      src: [
        [1, "first"],
        [2, "second"],
        [3, "third"],
      ],
      indexes: [],
    };
  return {
    t: Array.from({ length: 64 }, (_, i) => [i + 1, "word"]),
    c: kind === "point" ? null : [[101, 2]],
    audit: kind === "point" ? null : [],
  };
}

interface Watched {
  done: Settlement;
  error: unknown;
}

/**
 * Runs one case: fills the kind's data, parks its read, cancels the statement with the case's
 * reason, closes the owner, then releases the read. Records the observations the laws read.
 */
export async function runParkedReadCase(
  testCase: ParkedReadCase,
  reasonValue: unknown,
): Promise<ParkedReadObservation> {
  const spec = kindSpec(testCase.kind);
  let armed = false;
  const executions: Execution[] = [];
  const native = createExecutor();
  const executor: Executor = {
    prepare(plan) {
      const prepared = native.prepare(plan);
      return {
        ...prepared,
        execute(request) {
          const execution = prepared.execute(request);
          if (armed) executions.push(execution);
          return execution;
        },
      };
    },
  };
  const owner = await openOwner(spec.family === "nested" ? undefined : 128 << 20, executor);
  const cancel = new AbortController();
  let holdings = () => 0;
  const watched: Watched[] = [];
  const atCleaned: number[] = [];
  const watch = (run: Run) => {
    const entry: Watched = { done: "pending", error: undefined };
    watched.push(entry);
    run.done.then(
      () => {
        entry.done = "resolved";
      },
      (error: unknown) => {
        entry.done = "rejected";
        entry.error = error;
      },
    );
    void run.cleaned.then(() => {
      atCleaned.push(holdings());
    });
  };
  const signalled = (context: RunContext): RunContext =>
    armed ? { ...context, signal: AbortSignal.any([context.signal, cancel.signal]) } : context;
  const openSession = owner.engine.openSession.bind(owner.engine);
  owner.engine.openSession = (clientId, generation, sessionId) => {
    const session = openSession(clientId, generation, sessionId);
    const run = session.run.bind(session);
    const runNow = session.runNow.bind(session);
    session.run = (statement, params, context) => {
      const result = run(statement, params, signalled(context));
      if (armed) watch(result);
      return result;
    };
    session.runNow = (statement, params, context) => {
      const result = runNow(statement, params, signalled(context));
      if (armed && result !== null && "continued" in result) watch(result.continued);
      return result;
    };
    return session;
  };
  const stackLimit = Error.stackTraceLimit;
  let read: Park | null = null;
  let closing: Promise<void> | null = null;
  try {
    Error.stackTraceLimit = 64;
    if (spec.family === "nested") await fillNested(owner, testCase.kind);
    else if (spec.family === "write") await fillWrite(owner, testCase.kind);
    else await fillSpill(owner);
    if (testCase.transaction) await owner.client.query("BEGIN");
    const parking = park(testCase.kind, owner.h.governor);
    read = parking;
    holdings = queryHoldings(owner.h.governor);
    armed = true;
    // Mutated by callbacks: held in an object, so no read of it is narrowed.
    const outcome: { client: Settlement | null; finished: boolean; atClose: number | null } = {
      client: null,
      finished: false,
      atClose: null,
    };
    if (testCase.consumer === "live")
      owner.client.subscribeLive(spec.sql, [], {
        onResult() {
          outcome.finished = true;
        },
        onError() {
          outcome.finished = true;
        },
      });
    else {
      outcome.client = "pending";
      void owner.client.query(spec.sql).then(
        () => {
          outcome.client = "resolved";
          outcome.finished = true;
        },
        () => {
          outcome.client = "rejected";
          outcome.finished = true;
        },
      );
    }
    await within(15000, () => parking.parked || outcome.finished);
    const running = executions.filter((execution) => execution.state === "running");
    const executedCauses: unknown[] = [];
    const atSettled: number[] = [];
    const drains = running.map((execution) => {
      execution.executed.then(
        () => undefined,
        (error: unknown) => {
          executedCauses.push(error instanceof Error ? error.cause : error);
        },
      );
      return execution.settled().then(() => {
        atSettled.push(holdings());
      });
    });
    if (!parking.parked) {
      parking.release();
      return {
        parked: false,
        executions: running.length,
        executedWhileParked: 0,
        executedCauses,
        doneWhileParked: null,
        clientWhileParked: outcome.client,
        doneErrors: [],
        runs: watched.length,
        earlySettled: 0,
        earlyCleaned: 0,
        earlyClosed: false,
        atSettled,
        atCleaned,
        atClose: null,
        data: null,
      };
    }
    cancel.abort(reasonValue);
    const target = watched[0];
    await forTurns(
      () =>
        executedCauses.length >= running.length &&
        target?.done !== "pending" &&
        outcome.client !== "pending",
    );
    const executedWhileParked = executedCauses.length;
    const doneWhileParked = target === undefined ? null : target.done;
    const clientWhileParked = outcome.client;
    const close = owner.close().then(() => {
      outcome.atClose = owner.h.governor.usedBytes;
    });
    closing = close;
    await forTurns(() => outcome.atClose !== null);
    const earlySettled = atSettled.length;
    const earlyCleaned = atCleaned.length;
    const earlyClosed = outcome.atClose !== null;
    parking.release();
    await Promise.all([close, ...drains]);
    await Promise.all(watched.map((entry, i) => watchedSettled(entry, i)));
    vi.restoreAllMocks();
    return {
      parked: true,
      executions: running.length,
      executedWhileParked,
      executedCauses,
      doneWhileParked,
      clientWhileParked,
      doneErrors: watched.map((entry) => entry.error),
      runs: watched.length,
      earlySettled,
      earlyCleaned,
      earlyClosed,
      atSettled,
      atCleaned,
      atClose: outcome.atClose,
      data: spec.write ? await writtenData(owner, testCase.kind) : null,
    };
  } finally {
    read?.release();
    vi.restoreAllMocks();
    Error.stackTraceLimit = stackLimit;
    await (closing ?? owner.close()).catch(() => undefined);
  }
}

/** A watched run's `done` settles after the read is released (a bounded wait). */
async function watchedSettled(entry: Watched, index: number): Promise<void> {
  await within(10000, () => entry.done !== "pending");
  if (entry.done === "pending") throw new Error(`run ${String(index)} never settled`);
}
