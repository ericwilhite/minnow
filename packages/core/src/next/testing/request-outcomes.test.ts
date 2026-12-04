/**
 * Every served standalone request is answered once (format/ledger.ts "Outcomes by kind"): a resend
 * gets the original answer and changes nothing, whatever changed in between, also after an owner
 * change. The lead's ruling (2026-12-02): an outcome that recorded nothing let a resent `DROP ...
 * IF EXISTS` drop a table created since, and a resent write that changed no row change rows.
 *
 * Law: owner/protocol.ts (the owner answers a recorded duplicate from the ledger: a committed
 * write gets `done` with `summary.replayed: true` and the original counts; a failure, the same
 * error code) and format/ledger.ts (a commit, and a standalone request's refusal, are recorded
 * durably by the frame that carries the request; the root's ledger checkpoints them).
 *
 * Generated: the request (an IF [NOT] EXISTS that skips, a write that matches no row, a conflict
 * that inserts nothing, a refusal while planned, a refusal while running, a write with an
 * effect) × whether a change that would alter a rerun comes between (the skipped table dropped,
 * the missing one created, the missing row inserted, the missing column added, ...) × the resend
 * on the same owner, after an owner change (the frame replays), or after a log recycle and an owner
 * change (the root's ledger checkpoint holds it) × strict or relaxed durability (#91 cost ruling:
 * a relaxed record with no effect is appended without starting a flush; a clean close or a
 * recycle still makes it durable) × sent as text or by a prepared handle.
 * Oracle: the first answer (command, rows, LSN; or the SQLSTATE) and the database as it stood
 * before the resend.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import {
  createReach,
  REQUEST_OUTCOME_REACH,
  TRANSACTION_END_IDENTITY_REACH,
  TRANSACTION_END_SEQUENCE_REACH,
  LOST_RUN_RESEND_REACH,
  IMPORT_DRAIN_LOST_REACH,
  IMPORT_DRAIN_DUPLICATE_REACH,
  IMPORT_DRAIN_RESEND_REACH,
  STRICT_OUTCOME_PUBLICATION_REACH,
  LOST_CANCELLATION_REPLY_REACH,
  RECOVERED_ACK_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { setup, until } from "./live-runtime.test-support.js";
import { FileStoreSession } from "../storage/file-store.js";
import { SimDisk } from "../storage/sim-disk.js";
import { MAX_OUTSTANDING_REQUESTS } from "../format/ledger.js";
import { chunkReads } from "../exec/scan.js";
import { createLowerer } from "../lower/create.js";
import { Governor, type Grant } from "../memory/governor.js";
import { composeEngine } from "../owner/compose.js";
import { OwnerServer } from "../owner/server.js";
import { ChunkReader } from "../page/reader.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { Harness, autocommit, batch, ints, powerLossImage, texts } from "../write/test-support.js";
import { IDLE_ARM_MS } from "../write/log.js";
import { raw } from "./owner-harness.js";
import { snapshotOwner } from "./snapshot-owner-support.js";
import { ProtocolClient } from "../owner/client.js";
import { TransactionEndedError } from "../owner/errors.js";
import type { ClientMessage, OwnerMessage } from "../owner/protocol.js";

vi.setConfig({ testTimeout: 600_000 });
// eslint-disable-next-line @typescript-eslint/unbound-method -- called with its session below
const flushLog = FileStoreSession.prototype.flushLog;

// The lead's #91 r9 ruling: a strict outcome cannot be observed before the record survives
// recovery. Drive the duplicate into the real owner and take a power cut at the first answer.
for (const seed of seedsFor("next-strict-outcome-publication", [0xd201, 0xd202]))
  it(`a strict outcome is not visible while its flush waits (seed ${String(seed)})`, async () => {
    const reach = createReach("strict outcome publication", STRICT_OUTCOME_PUBLICATION_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...STRICT_OUTCOME_PUBLICATION_REACH),
        fc.integer(),
        async (shape, value) => {
          reach.beginHistory();
          const db = await setup(undefined, undefined, "strict", new SimDisk());
          const planning = shape.startsWith("planning");
          const execution = shape.startsWith("execution");
          const noop = shape.startsWith("no-op");
          const loss = shape.startsWith("loss");
          const clientId = "c".repeat(32);
          const first = raw(db.server, clientId);
          const request = first.statement(
            1,
            planning
              ? "UPDATE t SET missing = $1 WHERE id = 1"
              : execution
                ? "INSERT INTO t VALUES (1, $1)"
                : noop
                  ? "UPDATE t SET v = $1 WHERE id = 9"
                  : "INSERT INTO t VALUES (9, $1)",
            [value],
          );
          const terminal = (m: { t: string }) => m.t === "done" || m.t === "error";
          let image: SimDisk;
          try {
            await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
            await db.client.query("INSERT INTO t VALUES (1, 0)");
            if (loss) {
              await db.client.query("BEGIN");
              await db.client.query("INSERT INTO t VALUES (2, 0)");
            }
            const before = db.h.path.appliedLsn;
            let entered = false;
            let release!: () => void;
            const held = new Promise<void>((resolve) => {
              release = resolve;
            });
            const spy = vi
              .spyOn(FileStoreSession.prototype, "flushLog")
              .mockImplementation(async function (this: FileStoreSession) {
                if (db.h.path.appliedLsn > before) {
                  entered = true;
                  await held;
                }
                return flushLog.call(this);
              });
            let replacement: Promise<unknown> | undefined;
            try {
              first.deliver(request);
              if (loss) {
                // A second session can enter the wait before the replacement closes admission.
                first.deliver({ ...request, session: 1, retry: true });
                replacement = db.client
                  .send({ t: "admin", op: "snapshotImportOpen", args: [] })
                  .promise.catch(() => undefined);
              }
              await until(() => entered || first.replies.some(terminal));
              expect(entered, "the request's flush is held before its first answer").toBe(true);
              // Send through a fresh session, not beside the original's own session queue.
              if (!loss) first.deliver({ ...request, session: 1, retry: true });
              expect(
                first.replies.filter(terminal),
                "neither delivery can answer before the flush",
              ).toEqual([]);
              expect(
                db.h.path.ledger.recorded(clientId, 1),
                "an unfinished flush has no published outcome",
              ).toBeUndefined();
              release();
              const answer = await first.reply(1);
              image = powerLossImage(db.h.disk);
              await until(() => first.replies.filter(terminal).length === 2);
              const [, duplicate] = first.replies.filter(terminal);
              if (loss) {
                expect(lossAnswer(answer)).toBe(
                  "error SessionLostError MINNOW_SESSION_LOST effect none",
                );
                expect(lossAnswer(duplicate)).toBe(
                  "error SessionLostError MINNOW_SESSION_LOST effect unknown",
                );
              } else if (noop) {
                expect(plainAnswer(answer)).toBe("done UPDATE 0");
                expect(duplicate).toMatchObject({ t: "done", summary: { replayed: true } });
              } else {
                const sqlState = planning ? "42703" : "23505";
                expect(answer).toMatchObject({ t: "error", error: { props: { sqlState } } });
                expect(duplicate).toMatchObject({
                  t: "error",
                  error: { name: "RecordedFailureError", props: { sqlState } },
                });
              }
            } finally {
              release();
              spy.mockRestore();
              await replacement;
            }
          } finally {
            await db.close();
          }

          const reopened = await setup(undefined, undefined, "strict", image);
          try {
            // Each request could take effect now, were its first outcome not durable.
            if (planning) await reopened.client.query("ALTER TABLE t ADD COLUMN missing INT");
            if (execution) await reopened.client.query("DELETE FROM t WHERE id = 1");
            if (noop) await reopened.client.query("INSERT INTO t VALUES (9, 0)");
            if (loss) await reopened.client.query("UPDATE t SET v = 3 WHERE id = 1");
            const retry = raw(reopened.server, clientId, 2);
            retry.deliver({ ...request, retry: true, generation: 2 });
            const answer = await retry.reply(1);
            if (noop)
              expect(answer).toMatchObject({ t: "done", summary: { rowCount: 0, replayed: true } });
            else
              expect(answer).toMatchObject({ t: "error", error: { name: "RecordedFailureError" } });
            expect(
              (
                await reopened.client.query(
                  planning ? "SELECT missing FROM t" : "SELECT id, v FROM t ORDER BY id",
                )
              ).rows(),
            ).toEqual(
              planning
                ? [[null]]
                : execution
                  ? []
                  : noop
                    ? [
                        [1, 0],
                        [9, 0],
                      ]
                    : [[1, 3]],
            );
            reach.reach(shape);
          } finally {
            await reopened.close();
          }
        },
      ),
      { seed, numRuns: 24 },
    );
    reach.assertReached();
  });

for (const seed of seedsFor("next-lost-cancellation-reply", [0xd221, 0xd222]))
  it(`a lost cancellation reply cannot revive a queued write (seed ${String(seed)})`, async () => {
    const reach = createReach("lost cancellation reply", LOST_CANCELLATION_REPLY_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...LOST_CANCELLATION_REPLY_REACH),
        fc.integer({ min: 2, max: 2147483647 }),
        async (shape, id) => {
          reach.beginHistory();
          const db = await setup(undefined, undefined, "strict", new SimDisk());
          const writer = new ProtocolClient();
          const first = new MessageChannel();
          const second = new MessageChannel();
          let blockerAnswered = false;
          let cancelled = false;
          let dropped: OwnerMessage | undefined;
          let target: number | undefined;
          let held = false;
          let reopened: Awaited<ReturnType<typeof setup>> | undefined;
          let releaseFlush!: () => void;
          const flush = new Promise<void>((resolve) => {
            releaseFlush = resolve;
          });
          try {
            db.server.accept({
              get onmessage() {
                return first.port1.onmessage;
              },
              set onmessage(fn) {
                first.port1.onmessage = fn;
              },
              postMessage(message, transfer) {
                const m = message as OwnerMessage;
                if (m.t === "error" || m.t === "done") {
                  if (m.seq === target) {
                    dropped = m;
                    return;
                  }
                  blockerAnswered = true;
                }
                first.port1.postMessage(message, transfer);
              },
            });
            first.port1.addEventListener("message", (event) => {
              if ((event.data as ClientMessage).t === "cancel") cancelled = true;
            });
            await writer.connect(first.port2);
            await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
            await db.client.query("BEGIN");
            await db.client.query("INSERT INTO t VALUES (1)");
            // Keep the writer busy until the cancel has reached the owner's session queue.
            const blocker = writer.query("CREATE TABLE h (x INT)");
            const request = writer.send({
              t: "statement",
              session: 0,
              text: "INSERT INTO t VALUES ($1)",
              prepared: null,
              params: [id],
              knownColumnsVersion: -1,
              result: { windowBytes: 65536, frameRows: null, wantRows: false },
            });
            target = request.seq;
            const answer = request.promise.then(
              (result) => result.summary.command,
              (error: unknown) => (error instanceof Error ? error.name : error),
            );
            writer.cancel(request.seq);
            await until(() => cancelled);
            expect(blockerAnswered).toBe(false);
            const spy = shape.endsWith("held flush")
              ? vi.spyOn(FileStoreSession.prototype, "flushLog").mockImplementation(async function (
                  this: FileStoreSession,
                ) {
                  if (blockerAnswered) {
                    held = true;
                    await flush;
                  }
                  return flushLog.call(this);
                })
              : undefined;
            try {
              await db.client.query("COMMIT");
              await blocker;
              if (spy !== undefined) {
                await until(() => held || dropped !== undefined);
                expect(held, "cancellation must have a flush before its reply").toBe(true);
                expect(dropped, "no cancellation may be observed before the flush").toBeUndefined();
                releaseFlush();
              }
              await until(() => dropped !== undefined);
            } finally {
              releaseFlush();
              spy?.mockRestore();
            }
            expect(dropped).toMatchObject({
              t: "error",
              error: { name: "CancelledError", props: { sqlState: "57014" } },
            });
            if (shape.startsWith("restart"))
              reopened = await setup(undefined, undefined, "strict", powerLossImage(db.h.disk));
            const current = reopened ?? db;
            current.server.accept(second.port1);
            await writer.reconnect(second.port2);
            expect(await answer, "reconnect must not revive the cancelled write").toBe(
              "CancelledError",
            );
            expect((await current.client.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([
              [1],
            ]);
            reach.reach(shape);
          } finally {
            writer.close();
            for (const port of [first.port1, first.port2, second.port1, second.port2]) port.close();
            await reopened?.close();
            await db.close();
          }
        },
      ),
      { seed, numRuns: 24 },
    );
    reach.assertReached();
  });

it("strict record-only flushes reuse bounded metadata headroom and then release it", async () => {
  const before = Governor.observeHoldings;
  let metadata: Grant | undefined;
  Governor.observeHoldings = (grant) => {
    if (grant.label === "write path metadata") metadata = grant;
  };
  const metadataGrant = () => {
    if (metadata === undefined) throw new Error("No write-path metadata grant");
    return metadata;
  };
  const free = () => {
    const grant = metadataGrant();
    return grant.held - grant.allocated;
  };
  vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });
  try {
    const opened = await setup();
    const { client, h } = opened;
    try {
      await client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
      await client.query("INSERT INTO t VALUES (1, 1)");
      await vi.advanceTimersByTimeAsync(IDLE_ARM_MS);
      const idle = free();
      const noop = () => client.query("UPDATE t SET v = 2 WHERE id = -1");
      await noop();
      const warm = free();
      const warmHolding = metadataGrant().held;
      expect(warm, "record-only flush keeps the writer's headroom warm").toBeGreaterThan(idle);
      for (let i = 0; i < 128; i++) {
        await noop();
        expect(free(), "the same bounded grant is reused, not accumulated").toBe(warm);
        expect(metadataGrant().held, "the grant never grows to keep more log records").toBe(
          warmHolding,
        );
      }
      await client.query("UPDATE t SET v = 3 WHERE id = 1");
      expect(free(), "an effect frame retires the warm headroom").toBeLessThan(warm);
      await noop();
      expect(free()).toBeGreaterThan(idle);
      await vi.advanceTimersByTimeAsync(IDLE_ARM_MS);
      expect(free(), "the idle log retires the warm headroom").toBeLessThan(warm);
      expect((await client.query("SELECT v FROM t")).rows()).toEqual([[3]]);
    } finally {
      await opened.close();
    }
    expect(h.governor.usedBytes).toBe(0);
  } finally {
    vi.useRealTimers();
    Governor.observeHoldings = before;
  }
});

/** One request, and the change that would make running it again do something else. */
const KINDS = {
  "create if not exists skip": {
    sql: "CREATE TABLE IF NOT EXISTS t (id INT PRIMARY KEY, v INT)",
    change: "DROP TABLE t",
  },
  "drop if exists skip": { sql: "DROP TABLE IF EXISTS u", change: "CREATE TABLE u (id INT)" },
  "create index if not exists skip": {
    sql: "CREATE INDEX IF NOT EXISTS tv ON t (v)",
    change: "DROP INDEX tv",
  },
  "create table as skip": {
    sql: "CREATE TABLE IF NOT EXISTS t AS SELECT 1 AS id",
    change: "DROP TABLE t",
  },
  "update matching no row": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "delete matching no row": {
    sql: "DELETE FROM t WHERE id = 9",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  "insert that conflicts": {
    sql: "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO NOTHING",
    change: "DELETE FROM t WHERE id = 1",
  },
  "refused while planned": {
    sql: "INSERT INTO t (id, w) VALUES (5, 1)",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
  "refused while running": {
    sql: "INSERT INTO t VALUES (1, 5)",
    change: "DELETE FROM t WHERE id = 1",
  },
  "write with an effect": {
    sql: "INSERT INTO t VALUES (7, 7)",
    change: "DELETE FROM t WHERE id = 7",
  },
  // #91 r4 review: its resend answered CommittedWithoutResultError; it changed no row, so it
  // returned none, and the true answer is known.
  "update returning, matching no row": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9 RETURNING id",
    change: "INSERT INTO t VALUES (9, 0)",
  },
  // #91 r5 review: a resend answered with columns from a plan made at resend time, so after a
  // catalog change it reported columns its first answer never had. Lead's ruling: a resend gets
  // its first answer or CommittedWithoutResultError, never a different one.
  "update returning, a column added": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9 RETURNING *",
    change: "ALTER TABLE t ADD COLUMN w TEXT",
  },
  "delete returning, a column renamed": {
    sql: "DELETE FROM t WHERE id = 9 RETURNING *",
    change: "ALTER TABLE t RENAME COLUMN v TO renamed",
  },
  "delete returning, its column dropped": {
    sql: "DELETE FROM t WHERE id = 9 RETURNING v",
    change: "DROP INDEX tv; ALTER TABLE t DROP COLUMN v",
  },
  // A standalone query is at-least-once (R16.2; format/ledger.ts "Outcomes by kind"): no record
  // of its refusal, so its resend runs again on any owner, including after a schema change.
  "query refused while planned": {
    sql: "SELECT w FROM t",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
  "query-only syntax refusal": {
    sql: "SELECT 1 +",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
  "unclassified syntax refusal": {
    sql: "SELECT 1 +",
    change: "ALTER TABLE t ADD COLUMN w INT",
  },
} as const;
type Kind = keyof typeof KINDS;

const caseArb = fc.record({
  kind: fc.constantFrom(...(Object.keys(KINDS) as Kind[])),
  change: fc.boolean(),
  resend: fc.constantFrom(
    "same owner" as const,
    "after an owner change" as const,
    "after a log recycle and an owner change" as const,
    "after a power cut" as const,
  ),
  durability: fc.constantFrom("strict" as const, "relaxed" as const),
  /**
   * Sent as text, or by a prepared handle (#87 r5 review, owed to #91: a handle's refusal was kept
   * in memory only and replayed without its SQLSTATE). After an owner change the new connection
   * has no handle: the resend carries its SQL and prepared types, as ProtocolClient's does. A
   * write refused while planned has no handle (its Prepare fails), so it is sent as text. A
   * prepared SELECT is first valid, then invalidated before executing it by handle alone.
   */
  via: fc.constantFrom("text" as const, "prepared" as const),
});
/**
 * A strict answer waits for its record to be durable (format/ledger.ts): a power cut right after
 * it keeps the record (#91 r4 review: three mutants that answered first survived, because every
 * resend came after a clean close). A relaxed record may be lost to a power cut, as the newest
 * relaxed commits may.
 */
const powerCutStrict = (c: Case): Case =>
  c.resend === "after a power cut" ? { ...c, durability: "strict" } : c;
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;
/** Their change alters the catalog the statement's RETURNING columns were planned from. */
const CATALOG_CHANGES: ReadonlySet<Kind> = new Set([
  "update returning, a column added",
  "delete returning, a column renamed",
  "delete returning, its column dropped",
]);
type Db = Awaited<ReturnType<typeof setup>>;

/** What the database holds: its tables, its indexes, and every row of t and u. */
async function dump(db: Db): Promise<string> {
  const rows = async (table: string) => {
    try {
      const r = await db.client.query(`SELECT * FROM ${table}`);
      return JSON.stringify(
        r
          .rows()
          .map((row) => row.map(String))
          .sort(),
      );
    } catch {
      return "absent";
    }
  };
  const catalog = db.h.path.catalog;
  return JSON.stringify({
    tables: catalog.tables.map((table) => table.name).sort(),
    indexes: catalog.tables.flatMap((table) => table.indexes.map((index) => index.name)).sort(),
    t: await rows("t"),
    u: await rows("u"),
  });
}

/** The columns a `done` answered: names and types (none sent and none at all read the same). */
function columnsOf(message: unknown): string {
  return JSON.stringify((message as { columns?: unknown }).columns ?? []);
}

/** The answer a client sees: the command, rows and LSN of a `done`, or an error's SQLSTATE. */
function answer(message: unknown): string {
  const m = message as {
    t: string;
    summary?: { command: string; rowCount: number | null; lsn: number | null };
    error?: { props?: { sqlState?: string } };
  };
  return m.t === "done"
    ? `done ${String(m.summary?.command)} ${String(m.summary?.rowCount)} @${String(m.summary?.lsn)}`
    : `error ${String(m.error?.props?.sqlState)}`;
}

for (const seed of seedsFor("next-request-outcomes", [0xd1a1, 0xd1a2]))
  it(`a resend gets the first answer and changes nothing (seed ${String(seed)})`, async () => {
    const reach = createReach("request outcomes", REQUEST_OUTCOME_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb.map(powerCutStrict), async (c: Case) => {
        reach.beginHistory();
        const powerCut = c.resend === "after a power cut";
        let db = await setup(
          undefined,
          undefined,
          c.durability,
          powerCut ? new SimDisk() : undefined,
        );
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await db.client.query("INSERT INTO t VALUES (1, 0)");
          await db.client.query("CREATE INDEX tv ON t (v)");
          const { sql, change } = KINDS[c.kind];
          let client = raw(db.server);
          const invalidSyntax = c.kind.endsWith("syntax refusal");
          const queryOnly = c.kind === "query-only syntax refusal";
          const prepared =
            c.via === "prepared" && !invalidSyntax && c.kind !== "refused while planned";
          const query = c.kind === "query refused while planned";
          const seq = prepared ? 2 : 1;
          if (prepared) {
            if (query) await db.client.query(change);
            client.deliver({ ...client.statement(1, ""), t: "prepare", id: 1, text: sql });
            expect((await client.reply(1)).t, `${sql}: prepared`).toBe("prepared");
            if (query) await db.client.query("ALTER TABLE t DROP COLUMN w");
          }
          const request = prepared
            ? client.statement(seq, null as unknown as string, [], { prepared: 1, text: null })
            : client.statement(seq, sql, [], queryOnly ? { queryOnly: true } : {});
          const kept = () =>
            db.h.path.ledger.checkpoint().flatMap((entry) => entry.outcomes).length;
          const keptBefore = kept();
          // A slow log flush (honest: a write is durable only once its flush ran), so an answer
          // sent before its record is durable reaches the client before the record does.
          const slow = powerCut
            ? vi.spyOn(FileStoreSession.prototype, "flushLog").mockImplementation(async function (
                this: FileStoreSession,
              ) {
                await new Promise((resolve) => setTimeout(resolve, 20));
                return flushLog.call(this);
              })
            : null;
          client.deliver(request);
          const first = await client.reply(seq);
          // The disk as a power cut now would leave it, taken as the answer arrives.
          const image = powerCut ? powerLossImage(db.h.disk) : null;
          slow?.mockRestore();
          if (query || queryOnly) {
            expect(answer(first), `${sql}: first execution fails to plan`).toBe(
              queryOnly ? "error 42601" : "error 42703",
            );
            expect(kept(), `${sql}: a query's refusal leaves no durable record`).toBe(keptBefore);
          }
          expect(first.t, `${sql}: answered`).toMatch(/^(done|error)$/);
          if (first.t === "error")
            expect(
              (first as { error: { props?: { sqlState?: string } } }).error.props?.sqlState,
              `${sql}: refused with a SQLSTATE`,
            ).toBeDefined();
          if (first.t === "done")
            expect(
              (first as { summary: { lsn: number | null } }).summary.lsn,
              `${sql}: recorded`,
            ).not.toBeNull();
          if (image !== null) {
            await db.close();
            db = await setup(undefined, undefined, c.durability, image);
            client = raw(db.server);
          }
          if (c.change) {
            for (const statement of change.split("; ")) await db.client.query(statement);
            reach.reach("changed in between");
          } else reach.reach("unchanged in between");
          if (c.resend !== "same owner" && c.resend !== "after a power cut") {
            // A recycle checkpoints the ledger into the root: the outcome then comes from the
            // root, not from replaying the frame that recorded it.
            if (c.resend === "after a log recycle and an owner change")
              await (db.h.path as unknown as { recycleLog(): Promise<void> }).recycleLog();
            await db.changeOwner();
            client = raw(db.server);
          }
          const before = await dump(db);
          client.deliver(
            prepared && c.resend !== "same owner"
              ? { ...request, retry: true, text: sql, parameterTypes: [] }
              : { ...request, retry: true },
          );
          const replies = () =>
            client.replies.filter(
              (message) =>
                (message.t === "done" || message.t === "error") &&
                "seq" in message &&
                message.seq === seq,
            );
          const expected = c.resend === "same owner" ? 2 : 1;
          await until(() => replies().length === expected);
          const resent = replies()[expected - 1];
          // An at-least-once standalone SELECT reruns on any owner (R16.2).
          const rerun = query || queryOnly;
          if (CATALOG_CHANGES.has(c.kind) && c.change) {
            // Planned again at another catalog version: its first columns are not known, so
            // its rows are answered as lost, never as other columns.
            expect(
              (resent as { error?: { name?: string } }).error?.name,
              `${sql}: after ${change}, its rows are lost`,
            ).toBe("CommittedWithoutResultError");
            reach.reach("catalog changed: rows answered as lost");
          } else {
            expect(answer(resent), `${sql}: the resend's answer`).toBe(
              query ? (c.change ? "done SELECT 1 @null" : "error 42703") : answer(first),
            );
            if (resent?.t === "done" && !rerun)
              expect(columnsOf(resent), `${sql}: the first answer's columns`).toBe(
                columnsOf(first),
              );
          }
          if (invalidSyntax) {
            expect(answer(resent)).toBe("error 42601");
            expect(resent?.t === "error" && resent.error.name === "RecordedFailureError").toBe(
              !queryOnly,
            );
          }
          if (
            c.kind === "update returning, matching no row" ||
            (CATALOG_CHANGES.has(c.kind) && !c.change)
          )
            expect(
              (resent as { frames?: unknown[] }).frames?.length,
              `${sql}: no rows, as first answered`,
            ).toBe(0);
          if (resent?.t === "done" && !rerun)
            expect(
              (resent as { summary: { replayed: boolean } }).summary.replayed,
              `${sql}: replayed`,
            ).toBe(true);
          expect(await dump(db), `${sql}: the resend changed nothing`).toBe(before);
          reach.reach(c.kind);
          reach.reach(`resent ${c.resend}`);
          reach.reach(c.durability);
          reach.reach(first.t === "done" ? "first answer done" : "first answer refused");
          if (prepared)
            reach.reach(first.t === "done" ? "by prepared handle" : "by prepared handle, refused");
          if (query && prepared && c.change && c.resend === "same owner")
            reach.reach("invalidated prepared query resent on the same owner");
          if (query && prepared && c.change && powerCut)
            reach.reach("invalidated prepared query resent after a power cut");
          if (queryOnly && c.resend === "same owner")
            reach.reach("query-only syntax refusal resent on the same owner");
          if (queryOnly && powerCut)
            reach.reach("query-only syntax refusal resent after a power cut");
        } finally {
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 80,
        // Every kind with its change, each resend mode in turn.
        examples: [
          ...(Object.keys(KINDS) as Kind[]).map((kind, k): [Case] => [
            powerCutStrict({
              kind,
              change: true,
              resend:
                (
                  [
                    "same owner",
                    "after an owner change",
                    "after a log recycle and an owner change",
                    "after a power cut",
                  ] as const
                )[k % 4] ?? "same owner",
              durability: k % 2 === 0 ? ("strict" as const) : ("relaxed" as const),
              via: k % 2 === 0 ? ("text" as const) : ("prepared" as const),
            }),
          ]),
          ...(["same owner", "after a power cut"] as const).map((resend): [Case] => [
            {
              kind: "query refused while planned",
              change: true,
              resend,
              durability: "strict",
              via: "prepared",
            },
          ]),
          ...(["same owner", "after a power cut"] as const).map((resend): [Case] => [
            {
              kind: "query-only syntax refusal",
              change: true,
              resend,
              durability: "strict",
              via: "text",
            },
          ]),
        ],
      },
    );
    reach.assertReached();
  });

it("a refusal inside a transaction replays its SQLSTATE", async () => {
  // #87 r4 review (P3, owed to #91): a resent statement refused inside a transaction answered
  // RecordedFailureError without its SQLSTATE, so the caller could not tell 42703 from 42P07.
  // Law: owner/protocol.ts "Exactly-once": a duplicate gets the original answer (the same error).
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE src (v INT)");
    const client = raw(db.server);
    client.deliver(client.statement(1, "BEGIN"));
    expect((await client.reply(1)).t).toBe("done");
    const request = client.statement(2, "CREATE TABLE x AS SELECT i FROM src");
    client.deliver(request);
    const first = (await client.reply(2)) as {
      t: string;
      error?: { props?: { sqlState?: string } };
    };
    expect(first.error?.props?.sqlState, "the first refusal").toBe("42703");
    client.deliver({ ...request, retry: true });
    await until(
      () => client.replies.filter((message) => "seq" in message && message.seq === 2).length === 2,
    );
    const resent = client.replies.filter((message) => "seq" in message && message.seq === 2)[1] as {
      t: string;
      error?: { props?: { sqlState?: string } };
    };
    expect(resent.t).toBe("error");
    expect(resent.error?.props?.sqlState, "the resend's refusal").toBe("42703");
  } finally {
    await db.close();
  }
});

it("a relaxed request that changed nothing arms no timer", async () => {
  // Law: the lead's #91 cost ruling (2026-12-02), Gate D (zero idle wakeups): in relaxed
  // durability a request with no effect, or a refused one, is recorded without arming a flush or
  // idle timer. #91 r3 committed a request-only frame through the log's group commit, which armed
  // its 5 ms flush timer for each group. A zero-delay yield inside the statement is no wakeup.
  const db = await setup(undefined, undefined, "relaxed");
  try {
    await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
    await db.client.query("INSERT INTO t VALUES (1, 0)");
    // The setup's own flush and idle header run first.
    await new Promise((resolve) => setTimeout(resolve, 200));
    const statements: Array<[string, string]> = [
      ["no row updated", "UPDATE t SET v = v + 1 WHERE id = 9"],
      ["no row deleted", "DELETE FROM t WHERE id = 9"],
      ["conflict inserts nothing", "INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO NOTHING"],
      ["skip", "CREATE TABLE IF NOT EXISTS t (id INT)"],
      ["refused while running", "INSERT INTO t VALUES (1, 5)"],
      ["refused while planned", "INSERT INTO t (id, w) VALUES (5, 1)"],
    ];
    for (const [label, sql] of statements) {
      const timers = vi.spyOn(globalThis, "setTimeout");
      try {
        for (let k = 0; k < 20; k++)
          await db.client.query(sql).then(
            () => undefined,
            () => undefined,
          );
        const deferred = timers.mock.calls.filter(([, delay]) => (delay ?? 0) > 0);
        expect(deferred.length, `${label}: deferred timers armed`).toBe(0);
      } finally {
        timers.mockRestore();
      }
    }
  } finally {
    await db.close();
  }
});

/**
 * A client port to `server` that records what the client posts and what it receives, and can
 * deliver a message again on the same connection.
 */
function tappedLink(server: Db["server"]) {
  const channel = new MessageChannel();
  server.accept(channel.port1);
  const inner = channel.port2;
  const sent: Array<Record<string, unknown>> = [];
  const received: Array<Record<string, unknown>> = [];
  let handler: ((event: MessageEvent) => void) | null = null;
  inner.onmessage = (event: MessageEvent) => {
    received.push(event.data as Record<string, unknown>);
    handler?.(event);
  };
  const port = {
    postMessage(message: Record<string, unknown>, transfer: Transferable[] = []) {
      sent.push(structuredClone(message));
      inner.postMessage(message, transfer);
    },
    get onmessage() {
      return handler;
    },
    set onmessage(value) {
      handler = value;
    },
    close() {
      inner.close();
    },
  } as unknown as MessagePort;
  return {
    port,
    sent,
    received,
    again: (message: Record<string, unknown>) => {
      inner.postMessage(message);
    },
    close: () => {
      channel.port1.close();
      inner.close();
    },
  };
}

const endArb = fc
  .record({
    end: fc.constantFrom("COMMIT" as const, "ROLLBACK" as const, "END" as const, "ABORT" as const),
    /** SQL on session 0, or `begin`/`commit`/`rollback` requests on session 1. */
    via: fc.constantFrom("SQL" as const, "session requests" as const),
    wrote: fc.boolean(),
    /** A statement fails in the ended transaction first: its COMMIT then rolls back. */
    failed: fc.boolean(),
    next: fc.constantFrom(
      "next BEGIN pipelined" as const,
      "next BEGIN after the answer" as const,
      "no next transaction" as const,
    ),
    duplicate: fc.constantFrom("plain" as const, "retry" as const),
    /**
     * Comments around the SQL BEGIN and end (#91 r4 review: the client's lexer ended a block comment
     * at its first closing mark, so it read a COMMIT behind a nested comment as another statement
     * and kept naming the transaction that COMMIT ended; PostgreSQL's block comments nest).
     */
    comments: fc.constantFrom(
      "none" as const,
      "block" as const,
      "nested block" as const,
      "line" as const,
      "trailing" as const,
    ),
    /**
     * A BEGIN refused inside the ended transaction before its end (#91 r4 review: the client named
     * the refused BEGIN and the owner did not, so the end was refused with TransactionEndedError and
     * the transaction stayed open, holding the writer turn). A scoped BEGIN is a statement of a
     * `db.transaction()` scope; an unplannable one is SQL.
     */
    refused: fc.constantFrom(
      "none" as const,
      "after a failed statement" as const,
      "a second BEGIN" as const,
      "an unplannable BEGIN" as const,
      "a scoped BEGIN" as const,
    ),
    /**
     * A request on the session, inside the ended transaction, cancelled while it waits behind a
     * long statement (#91 r5 review P2: a BEGIN cancelled while queued was never named by the owner,
     * so the transaction's own COMMIT was refused with TransactionEndedError and the transaction
     * stayed open, holding the writer turn). Never admitted, never run: the end ends the
     * transaction as it would have without it.
     */
    cancelled: fc.constantFrom(
      "none" as const,
      "BEGIN" as const,
      "COMMIT" as const,
      "ROLLBACK" as const,
      "plain statement" as const,
    ),
  })
  .map((c) =>
    c.refused === "a scoped BEGIN"
      ? { ...c, via: "session requests" as const }
      : c.refused === "an unplannable BEGIN"
        ? { ...c, via: "SQL" as const }
        : c,
  );
/** Whether a promise has settled, after the owner has had its turn to answer. */
async function settled(promise: Promise<unknown>): Promise<boolean> {
  let done = false;
  promise.then(
    () => (done = true),
    () => (done = true),
  );
  await new Promise((resolve) => setTimeout(resolve, 20));
  return done;
}
/** Rows enough that a result read one frame at a time holds its session for several frames. */
const LONG = "INSERT INTO long SELECT g FROM generate_series(1, 20000) AS s(g)";

// format/ledger.ts: recovery keeps the protocol window, not all outcomes since the root.
// A lower sequence can publish after a higher one; its older ACK must not undo the newer one.
for (const seed of seedsFor("next-recovered-ack", [0xd211, 0xd212]))
  it(`recovery preserves the acknowledged request prefix (seed ${String(seed)})`, async () => {
    const reach = createReach("recovered ACK", RECOVERED_ACK_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...RECOVERED_ACK_REACH),
        fc.integer({ min: 1, max: 44 }),
        async (kind, extra) => {
          reach.beginHistory();
          const db = await setup(undefined, undefined, "strict", new SimDisk());
          const id = "c".repeat(32);
          const lastAck = MAX_OUTSTANDING_REQUESTS + extra;
          const readSeq = lastAck + 1;
          const lateSeq = lastAck + 2;
          const firstSeq = lastAck + 3;
          const noOp = "UPDATE t SET id = 1 WHERE id = 0";
          const sql =
            kind === "refusal"
              ? "UPDATE t SET missing = 1"
              : kind === "commit"
                ? "INSERT INTO t VALUES (2)"
                : noOp;
          const conn = raw(db.server, id);
          const late = conn.statement(lateSeq, noOp, [], { resolvedThrough: lastAck - 2 });
          const first = conn.statement(firstSeq, sql, [], { resolvedThrough: lastAck, session: 1 });
          let cut: SimDisk;
          let firstAnswer: string;
          try {
            await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
            await db.client.query("CREATE TABLE long (id INT)");
            await db.client.query(LONG);
            for (let seq = 1; seq <= lastAck; seq++) {
              conn.acknowledge(seq - 1);
              conn.deliver(conn.statement(seq, noOp));
              expect((await conn.reply(seq)).t).toBe("done");
            }
            conn.deliver(
              conn.statement(readSeq, "SELECT * FROM long", [], {
                result: { windowBytes: 16 * 1024, frameRows: null, wantRows: true },
              }),
            );
            conn.deliver(late);
            conn.deliver(first);
            const original = await conn.reply(firstSeq);
            firstAnswer = answer(original);
            if (kind === "refusal") expect(firstAnswer).toBe("error 42703");
            else
              expect(original).toMatchObject({
                t: "done",
                summary: {
                  command: kind === "commit" ? "INSERT" : "UPDATE",
                  rowCount: kind === "commit" ? 1 : 0,
                },
              });
            expect(conn.replies.some((m) => "seq" in m && m.seq === lateSeq)).toBe(false);
            conn.deliver({ t: "cancel", target: readSeq, close: true });
            expect((await conn.reply(lateSeq)).t).toBe("done");
            cut = powerLossImage(db.h.disk);
          } finally {
            await db.close();
          }
          const reopened = await setup(undefined, undefined, "strict", cut);
          try {
            const restored = reopened.h.path.ledger
              .checkpoint()
              .find((entry) => entry.clientId === id);
            expect(restored?.outcomes.length).toBeLessThanOrEqual(MAX_OUTSTANDING_REQUESTS);
            expect(restored?.resolvedThrough).toBe(lastAck);
            expect(
              restored?.outcomes.map((outcome) => outcome.sequence).sort((a, b) => a - b),
            ).toEqual([lateSeq, firstSeq]);
            const retry = raw(reopened.server, id, 2);
            retry.deliver({ ...first, generation: 2, retry: true });
            const replay = await retry.reply(firstSeq);
            expect(answer(replay)).toBe(firstAnswer);
            if (replay.t === "done") expect(replay.summary.replayed).toBe(true);
            else
              expect(replay).toMatchObject({ t: "error", error: { name: "RecordedFailureError" } });
            retry.deliver({ ...late, generation: 2, retry: true });
            expect(await retry.reply(lateSeq)).toMatchObject({
              t: "done",
              summary: { replayed: true },
            });
            reach.reach(kind);
          } finally {
            await reopened.close();
          }
        },
      ),
      { seed, numRuns: 12 },
    );
    reach.assertReached();
  });

const COMMENTED = {
  none: (sql: string) => sql,
  block: (sql: string) => `/* c */ ${sql}`,
  "nested block": (sql: string) => `/* a /* nested */ b */ ${sql}`,
  line: (sql: string) => `-- c\n${sql}`,
  trailing: (sql: string) => `${sql} /* c */`,
} as const;

const answered = (message: Record<string, unknown> | undefined): string => {
  const m = message as
    | {
        t: string;
        summary?: { command: string; lsn: number | null };
        error?: { name?: string };
      }
    | undefined;
  return m?.t === "done"
    ? `done ${String(m.summary?.command)} @${String(m.summary?.lsn)}`
    : `error ${String(m?.error?.name)}`;
};

/**
 * Law: the lead's #91 ruling (2026-12-02): COMMIT and ROLLBACK carry the identity of the
 * transaction they end, so one delivered again never ends a different transaction; the owner
 * answers it as it first answered (protocol.ts "Exactly-once": a duplicate gets the original
 * answer and changes nothing). PostgreSQL ends only the transaction a COMMIT is sent in: a later
 * transaction stays open until its own end.
 * Oracle: the duplicate's answer is the first one; the later transaction is still open (its own
 * COMMIT commits its row); the table holds the rows the two transactions committed, serially.
 */
for (const seed of seedsFor("next-transaction-end-identity", [0xd1b1, 0xd1b2]))
  it(`a COMMIT or ROLLBACK delivered again never ends a later transaction (seed ${String(seed)})`, async () => {
    const reach = createReach("transaction end identity", TRANSACTION_END_IDENTITY_REACH);
    await fc.assert(
      fc.asyncProperty(endArb, async (c) => {
        reach.beginHistory();
        const db = await setup();
        const link = tappedLink(db.server);
        const other = new ProtocolClient();
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
          await db.client.query("CREATE TABLE long (id INT)");
          if (c.cancelled !== "none") await db.client.query(LONG);
          await other.connect(link.port);
          const sql = c.via === "SQL";
          const session = sql ? 0 : 1;
          const commented = COMMENTED[c.comments];
          const run = (text: string) =>
            other.query(text, [], { session }).then(
              () => true,
              () => false,
            );
          const begin = () =>
            (sql ? other.query(commented("BEGIN")) : other.begin(session)).then(
              () => true,
              () => false,
            );
          const commits = c.end === "COMMIT" || c.end === "END";
          const end = () =>
            (sql
              ? other.query(commented(c.end))
              : commits
                ? other.commit(session)
                : other.rollback(session)
            ).then(
              () => true,
              () => false,
            );
          await begin();
          if (c.wrote) await run("INSERT INTO t VALUES (1)");
          if (c.cancelled !== "none") {
            // A result the client has not read holds the session, so the next request waits
            // behind it however fast the owner is, and is cancelled before it starts (the owner
            // answers that cancel once the request reaches the front: owner/server.ts).
            const held = other.exportStream("SELECT * FROM long", [], {
              windowBytes: 16 * 1024,
              session,
            });
            const abort = new AbortController();
            const options = { signal: abort.signal };
            const queued =
              c.cancelled === "plain statement"
                ? other.query("INSERT INTO t VALUES (3)", [], { session, ...options })
                : c.cancelled === "BEGIN"
                  ? sql
                    ? other.query(commented("BEGIN"), [], options)
                    : other.begin(session, false, options)
                  : sql
                    ? other.query(commented(c.cancelled), [], options)
                    : c.cancelled === "COMMIT"
                      ? other.commit(session, options)
                      : other.rollback(session, options);
            expect(await settled(held.done), "the held statement still holds the session").toBe(
              false,
            );
            abort.abort();
            for await (const frame of held.frames) frame.release();
            expect((await held.done).command, "the held statement ran").toBe("SELECT");
            const cancelled = await queued.then(
              () => "ran",
              (error: unknown) => (error as { name?: string }).name ?? String(error),
            );
            // The caller gets its signal's reason, as `fetch` does (owner/client.ts).
            expect(cancelled, "cancelled while it waited").toBe("AbortError");
          }
          if (c.failed || c.refused === "after a failed statement")
            await run("INSERT INTO missing VALUES (1)");
          if (c.refused === "after a failed statement" || c.refused === "a second BEGIN")
            await begin();
          if (c.refused === "an unplannable BEGIN")
            await run(commented("BEGIN ISOLATION LEVEL bogus"));
          if (c.refused === "a scoped BEGIN")
            await other
              .send({
                t: "statement",
                session,
                text: "BEGIN",
                prepared: null,
                knownColumnsVersion: -1,
                params: [],
                queryOnly: false,
                scopedTransaction: true,
                result: { windowBytes: 1 << 20, frameRows: null, wantRows: true },
              })
              .promise.then(
                () => true,
                () => false,
              );
          // These leave the transaction failed: its COMMIT rolls back (PostgreSQL: a statement
          // that fails, a syntax error included, aborts the transaction; next/'s scope refuses
          // its BEGIN as a failed statement). A second BEGIN is a warning, or a refused request.
          const aborted =
            c.failed ||
            c.refused === "after a failed statement" ||
            c.refused === "an unplannable BEGIN" ||
            c.refused === "a scoped BEGIN";
          const ended = end();
          let later: Array<Promise<boolean>> = [];
          if (c.next === "next BEGIN pipelined") later = [begin(), run("INSERT INTO t VALUES (2)")];
          await ended;
          if (c.next === "next BEGIN after the answer")
            later = [begin(), run("INSERT INTO t VALUES (2)")];
          expect(await Promise.all(later), "the later transaction began and wrote").not.toContain(
            false,
          );
          const at = link.sent.findIndex((m) =>
            sql
              ? m.t === "statement" && m.text === commented(c.end)
              : m.t === (commits ? "commit" : "rollback"),
          );
          const ending = link.sent[at];
          // The last BEGIN this test sent before it, refused or not: the transaction is still
          // the one it named, and the owner names it so too.
          const begins = new Set([
            commented("BEGIN"),
            commented("BEGIN ISOLATION LEVEL bogus"),
            "BEGIN",
          ]);
          const opening = [...link.sent.slice(0, at)]
            .reverse()
            .find((m) => m.t === "begin" || (m.t === "statement" && begins.has(String(m.text))));
          if (ending === undefined || opening === undefined) throw new Error("no end was sent");
          expect(ending.transaction, "the end names its BEGIN").toBe(opening.seq);
          const replies = () =>
            link.received.filter(
              (m) => (m.t === "done" || m.t === "error") && m.seq === ending.seq,
            );
          const first = replies()[0];
          link.again({ ...ending, retry: c.duplicate === "retry" });
          // Requests on a session are served in order: once a later one is answered, the
          // duplicate was. One the client already acknowledged (`resolvedThrough`) is stale and
          // gets no answer (protocol.ts "Exactly-once"); any other gets the first answer.
          await other.query("SELECT 1", [], { session });
          expect(replies().length, "answered at most once more").toBeLessThanOrEqual(2);
          const again = replies()[1];
          if (again !== undefined) {
            expect(answered(again), "the duplicate's answer").toBe(answered(first));
            if (again.t === "done")
              expect((again as { summary: { replayed: boolean } }).summary.replayed).toBe(true);
            const durable =
              first?.t === "done" &&
              (first as { summary: { lsn: number | null } }).summary.lsn !== null;
            reach.reach(durable ? "answered from the ledger" : "answered from the remembered end");
          } else reach.reach("stale duplicate not answered");
          if (c.next !== "no next transaction") {
            // Still open: its own end commits its row.
            const own = await (sql ? other.query(commented("COMMIT")) : other.commit(session));
            expect(own.summary.command, "the later transaction's own COMMIT").toBe("COMMIT");
            expect(own.summary.lsn, "it committed its row").not.toBeNull();
            reach.reach("later transaction kept open");
          }
          const rows = (await db.client.query("SELECT id FROM t ORDER BY id")).rows();
          const expected = [
            ...(c.wrote && !aborted && commits ? [[1]] : []),
            ...(c.next === "no next transaction" ? [] : [[2]]),
          ];
          expect(rows, "the rows the two transactions committed").toEqual(expected);
          reach.reach(c.end);
          reach.reach(`via ${c.via}`);
          reach.reach(c.wrote ? "ended transaction wrote" : "ended transaction wrote nothing");
          if (c.failed) reach.reach("ended transaction failed");
          reach.reach(c.next);
          reach.reach(`duplicate ${c.duplicate}`);
          reach.reach(`comments: ${c.comments}`);
          reach.reach(`refused: ${c.refused}`);
          reach.reach(`cancelled while queued: ${c.cancelled}`);
        } finally {
          other.close();
          link.close();
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 48,
        examples: [
          // The ruling's case: a pipelined BEGIN after COMMIT, then the COMMIT again.
          [
            {
              end: "COMMIT",
              via: "SQL",
              wrote: false,
              failed: false,
              next: "next BEGIN pipelined",
              duplicate: "retry",
              comments: "none",
              refused: "none",
              cancelled: "none",
            },
          ],
          [
            {
              end: "ROLLBACK",
              via: "SQL",
              wrote: true,
              failed: false,
              next: "next BEGIN pipelined",
              duplicate: "plain",
              comments: "none",
              refused: "none",
              cancelled: "none",
            },
          ],
          [
            {
              end: "COMMIT",
              via: "session requests",
              wrote: true,
              failed: true,
              next: "next BEGIN after the answer",
              duplicate: "plain",
              comments: "none",
              refused: "none",
              cancelled: "none",
            },
          ],
          // #91 r4 review P-F: a nested comment hid the COMMIT and the next BEGIN from the client.
          [
            {
              end: "COMMIT",
              via: "SQL",
              wrote: true,
              failed: false,
              next: "next BEGIN after the answer",
              duplicate: "plain",
              comments: "nested block",
              refused: "none",
              cancelled: "none",
            },
          ],
          // #91 r4 review P-A: BEGIN refused with 25P02, then ROLLBACK.
          [
            {
              end: "ROLLBACK",
              via: "SQL",
              wrote: true,
              failed: false,
              next: "no next transaction",
              duplicate: "plain",
              comments: "none",
              refused: "after a failed statement",
              cancelled: "none",
            },
          ],
        ],
      },
    );
    reach.assertReached();
  });

it("a write lost with its connection before its commit point is executed by its resend", async () => {
  // L-C's minimal case for RESEND_AFTER_LOST_RUN_ANSWERS_57014 (#93 r6's owner-close-generated
  // property): an INSERT … SELECT held in its source's value load when its client reconnects. The
  // ledger recorded the lost run's own QueryCancelledError, and the resend answered
  // RecordedFailureError(MINNOW_QUERY_CANCELLED), 57014, with no row written.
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
  const a = new MessageChannel(),
    b = new MessageChannel();
  server.accept(a.port1);
  await client.connect(a.port2);
  // Read through an object: the spy below sets `reached`, which control flow cannot see.
  const hold = { armed: false, reached: false };
  let release = (): void => undefined;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const loadValues = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "loadValues")
    ?.value as (this: ChunkReader, from: number, to: number) => unknown;
  vi.spyOn(ChunkReader.prototype, "loadValues").mockImplementation(function (
    this: ChunkReader,
    from: number,
    to: number,
  ) {
    const result = loadValues.call(this, from, to) as Promise<void> | void;
    if (!(result instanceof Promise) || !hold.armed || hold.reached) return result;
    hold.reached = true;
    return result.then(() => gate);
  });
  try {
    await client.query("CREATE TABLE t (k int, v text)");
    await client.query("CREATE TABLE u (k int, v text)");
    const table = h.path.catalog.tables.find((def) => def.name === "t");
    if (table === undefined) throw new Error("table t missing");
    for (const [k, v] of [
      [1, "x".repeat(1 << 20)],
      [2, "y"],
    ] as const)
      await autocommit(h.path, (s) => s.table(table.id).insert(batch(ints([k]), texts([v])), null));
    publish();
    await h.path.quiesce();
    hold.armed = true;
    const copy = client.query("INSERT INTO u SELECT k, v FROM t");
    copy.catch(() => undefined);
    for (let i = 0; i < 64 && !hold.reached; i++) await new Promise((r) => setImmediate(r));
    expect(hold.reached, "held in its source's value load").toBe(true);
    // Reconnect: the old connection is dropped while the write runs; the client resends it.
    server.accept(b.port1);
    await client.reconnect(b.port2);
    release();
    const answer = await copy.then(
      () => "ok",
      (error: unknown) => `${(error as { code?: string }).code ?? ""} ${String(error)}`,
    );
    expect(answer, "its resend ran it").toBe("ok");
    const rows = (await client.query("SELECT count(*) AS n FROM u")).rows();
    expect(rows, "it committed once").toEqual([[2]]);
  } finally {
    release();
    vi.restoreAllMocks();
    client.close();
    for (const port of [a.port1, a.port2, b.port1, b.port2]) port.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    await engine.close();
    await h.close();
  }
});

/**
 * Requests that run, each with its answer and what `t` holds once it ran exactly once: run twice,
 * the UPDATE adds 2 and the INSERT is refused 23505.
 */
const LOST_KINDS = {
  "write with an effect": {
    sql: "INSERT INTO t VALUES (7, 7)",
    answer: "done INSERT 1",
    t: [
      ["1", "0"],
      ["7", "7"],
    ],
  },
  "update with an effect": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 1",
    answer: "done UPDATE 1",
    t: [["1", "1"]],
  },
  "update matching no row": {
    sql: "UPDATE t SET v = v + 1 WHERE id = 9",
    answer: "done UPDATE 0",
    t: [["1", "0"]],
  },
  "refused while running": {
    sql: "INSERT INTO t VALUES (1, 5)",
    answer: "error 23505",
    t: [["1", "0"]],
  },
  "create table": { sql: "CREATE TABLE u (id INT)", answer: "done CREATE TABLE", t: [["1", "0"]] },
} as const;
type LostKind = keyof typeof LOST_KINDS;

const lostArb = fc
  .record({
    kind: fc.constantFrom(...(Object.keys(LOST_KINDS) as LostKind[])),
    /**
     * Where the run is when its connection ends: waiting for the writer turn another session
     * holds (before its commit point), or with its strict commit waiting for the log flush (past
     * its commit point).
     */
    at: fc.constantFrom("waiting for the writer turn" as const, "its commit flushing" as const),
    by: fc.constantFrom("a reconnect" as const, "an owner change" as const),
    durability: fc.constantFrom("strict" as const, "relaxed" as const),
  })
  // A flush held open would hold the owner change's close; a relaxed commit waits for no flush.
  .map((c) =>
    c.at === "its commit flushing"
      ? { ...c, by: "a reconnect" as const, durability: "strict" as const }
      : c,
  );

/** The answer without its LSN: a resend that runs the request commits at a new one. */
function plainAnswer(message: unknown): string {
  const m = message as {
    t: string;
    summary?: { command: string; rowCount: number | null };
    error?: { name?: string; props?: { sqlState?: string } };
  };
  if (m.t !== "done") return `error ${String(m.error?.props?.sqlState ?? m.error?.name)}`;
  const count = m.summary?.rowCount;
  return `done ${String(m.summary?.command)}${count === null || count === undefined ? "" : ` ${String(count)}`}`;
}

/**
 * Law: the lead's ruling RESEND_AFTER_LOST_RUN_ANSWERS_57014 (2026-12-03), consistent with the #91
 * ruling: a run lost with its connection before its commit point has no outcome, so its resend
 * executes the request and it commits exactly once; a resend after the commit point gets the first
 * answer or CommittedWithoutResultError; 57014 is answered only to a request someone cancelled.
 * Found by #93 r6's owner-close-generated property: the lost run's own QueryCancelledError (or its
 * SessionLostError) was recorded as its outcome, and the resend answered RecordedFailureError.
 * Oracle: `LOST_KINDS` (the answer of one run, and `t` after one run); a duplicate of the resend
 * changes nothing.
 */
for (const seed of seedsFor("next-lost-run-resend", [0xd1d1, 0xd1d2]))
  it(`a run lost with its connection has no outcome: its resend runs it once (seed ${String(seed)})`, async () => {
    const reach = createReach("lost run resend", LOST_RUN_RESEND_REACH);
    await fc.assert(
      fc.asyncProperty(lostArb, async (c) => {
        reach.beginHistory();
        const flushing = c.at === "its commit flushing";
        const db = await setup(
          undefined,
          undefined,
          c.durability,
          flushing ? new SimDisk() : undefined,
        );
        let open = (): void => undefined;
        const gate = new Promise<void>((resolve) => {
          open = resolve;
        });
        let held = false;
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await db.client.query("INSERT INTO t VALUES (1, 0)");
          await db.client.query("CREATE TABLE h (id INT)");
          const { sql, answer: expected, t } = LOST_KINDS[c.kind];
          const id = "c".repeat(32);
          const first = raw(db.server, id, 1);
          if (flushing)
            vi.spyOn(FileStoreSession.prototype, "flushLog").mockImplementation(async function (
              this: FileStoreSession,
            ) {
              held = true;
              await gate;
              return flushLog.call(this);
            });
          else {
            // Another session holds the writer turn: the request waits before its commit point.
            await db.client.query("BEGIN");
            await db.client.query("INSERT INTO h VALUES (1)");
          }
          const request = first.statement(1, sql);
          first.deliver(request);
          const answeredFirst = () =>
            first.replies.find(
              (m) => (m.t === "done" || m.t === "error") && "seq" in m && m.seq === 1,
            );
          if (flushing) await until(() => held);
          else await new Promise((resolve) => setTimeout(resolve, 20));
          expect(answeredFirst(), "unanswered when its connection ends").toBeUndefined();
          let client: ReturnType<typeof raw>;
          if (c.by === "a reconnect") {
            client = raw(db.server, id, 2);
            open();
            vi.restoreAllMocks();
            if (!flushing) await db.client.query("COMMIT");
          } else {
            await db.changeOwner();
            // The holding session's transaction was lost with its owner.
            await db.client.query("ROLLBACK").catch(() => undefined);
            client = raw(db.server, id, 2);
          }
          client.deliver({ ...request, retry: true });
          const resent = await client.reply(1);
          const answer = plainAnswer(resent);
          expect(answer, "never the loss, never a cancellation nobody asked for").not.toMatch(
            /57014|SessionLostError|MINNOW_SESSION_LOST/,
          );
          expect(answer, "the answer of one run").toBe(expected);
          const replayed = (resent as { summary?: { replayed?: boolean } }).summary?.replayed;
          const name = (resent as { error?: { name?: string } }).error?.name;
          if (!flushing) {
            // Lost before its commit point: no outcome, so the resend ran it.
            expect(replayed ?? false, "run by its resend").toBe(false);
            expect(name, "run by its resend").not.toBe("RecordedFailureError");
          }
          reach.reach(
            replayed === true || name === "RecordedFailureError"
              ? "the recorded answer"
              : "run by its resend",
          );
          const rows = (await db.client.query("SELECT id, v FROM t ORDER BY id")).rows();
          expect(
            rows.map((row) => row.map(String)),
            "t after one run",
          ).toEqual(t);
          // Its own duplicate now gets the same answer and changes nothing.
          const once = await dump(db);
          client.deliver({ ...request, retry: true });
          const replies = () =>
            client.replies.filter(
              (m) => (m.t === "done" || m.t === "error") && "seq" in m && m.seq === 1,
            );
          await until(() => replies().length === 2);
          expect(plainAnswer(replies()[1]), "the duplicate's answer").toBe(answer);
          expect(await dump(db), "a duplicate of the resend changed nothing").toBe(once);
          reach.reach(c.kind);
          reach.reach(c.at);
          reach.reach(`lost by ${c.by}`);
          reach.reach(c.durability);
        } finally {
          open();
          vi.restoreAllMocks();
          await db.close();
        }
      }),
      {
        seed,
        // Without the examples both committed seeds meet the reach (#91 r7 review P3-5).
        numRuns: 48,
        // Every kind at each hold.
        examples: (Object.keys(LOST_KINDS) as LostKind[]).flatMap((kind, k) =>
          (["waiting for the writer turn", "its commit flushing"] as const).map((at) => [
            {
              kind,
              at,
              by:
                at === "its commit flushing" || k % 2 === 0
                  ? ("a reconnect" as const)
                  : ("an owner change" as const),
              durability:
                at === "its commit flushing" || k % 3 !== 0
                  ? ("strict" as const)
                  : ("relaxed" as const),
            },
          ]),
        ),
      },
    );
    reach.assertReached();
  });

const importLostArb = fc.record({
  kind: fc.constantFrom(...(Object.keys(LOST_KINDS) as LostKind[])),
  /**
   * Where the request is when the import drains its connection: waiting for the writer turn
   * another session holds, or queued behind another request of its session that is.
   */
  at: fc.constantFrom("running" as const, "queued behind a lost run" as const),
  resend: fc.constantFrom("on the same owner" as const, "after an owner restart" as const),
  succeeds: fc.boolean(),
  queued: fc.constantFrom(1, 5, 12, 15),
});

/** An answer for the oracle: its error's name, code and effect, or its command and count. */
function lossAnswer(message: unknown): string {
  const m = message as {
    t: string;
    error?: { name?: string; props?: { code?: string; sqlState?: string; effect?: string } };
  };
  if (m.t !== "error") return plainAnswer(message);
  const p = m.error?.props ?? {};
  return `error ${String(m.error?.name)} ${String(p.code ?? p.sqlState)}${
    p.effect === undefined ? "" : ` effect ${p.effect}`
  }`;
}

/**
 * Law: the lead's #91 r8 rulings 2 to 4 (#91 r7 review P-D1, P-D2): a request an import's drain
 * loses on an open connection is answered SessionLostError with no effect, never 57014 (nobody
 * cancelled it), and that answer is its outcome: a resend gets it again and never runs, on the
 * same owner and after an owner restart, when the import's source fails and the database is
 * kept. A loss nobody saw (its connection closed first) has no outcome instead (the property
 * above). Oracle: the first answer, and the database as it stood before the drain (the holder's
 * transaction is lost with it).
 */
for (const seed of seedsFor("next-import-drain-lost", [0xd1e1, 0xd1e2]))
  it(`a drained request keeps its answer only in the drained database (seed ${String(seed)})`, async () => {
    const reach = createReach("import drain lost", IMPORT_DRAIN_LOST_REACH);
    const source = await snapshotOwner("OPFS", "import-drain-source");
    const archive = await (async () => {
      try {
        const writer = await source.current.connect();
        await writer.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
        await writer.query("INSERT INTO t VALUES (100, 100)");
        await writer.query("CREATE TABLE h (id INT)");
        return await writer.exportSnapshot();
      } finally {
        await source.close();
      }
    })();
    await fc.assert(
      fc.asyncProperty(importLostArb, async (c) => {
        reach.beginHistory();
        const owner = await snapshotOwner("OPFS", "import-drain-lost");
        try {
          const cur = owner.current;
          const holder = await cur.connect();
          await holder.query("CREATE TABLE t (id INT PRIMARY KEY, v INT)");
          await holder.query("INSERT INTO t VALUES (1, 0)");
          await holder.query("CREATE TABLE h (id INT)");
          // Another session holds the writer turn: the requests wait before their commit point.
          await holder.query("BEGIN");
          await holder.query("INSERT INTO h VALUES (1)");
          const id = "e".repeat(32);
          const first = raw(cur.server, id, 1);
          const seq = c.at === "running" ? 1 : c.queued + 1;
          for (let n = 1; n < seq; n++)
            first.deliver(first.statement(n, "INSERT INTO h VALUES ($1)", [n + 1]));
          const request = first.statement(seq, LOST_KINDS[c.kind].sql);
          first.deliver(request);
          await new Promise((resolve) => setTimeout(resolve, 20));
          const terminal = (m: OwnerMessage) => m.t === "done" || m.t === "error";
          const final = (m: OwnerMessage): boolean => terminal(m) && m.seq === seq;
          expect(first.replies.filter(terminal), "waiting when the import starts").toEqual([]);
          const importer = await cur.connect();
          let fail = (): void => undefined;
          const failing = new Promise<void>((resolve) => {
            fail = resolve;
          });
          const importing = importer
            .importSnapshotStream(
              (async function* () {
                await failing;
                if (!c.succeeds) throw new Error("the import's source failed");
                yield archive.slice();
              })(),
            )
            .then(
              () => "imported",
              () => "the import failed",
            );
          try {
            await first.reply(seq);
          } finally {
            fail();
          }
          expect(await importing).toBe(c.succeeds ? "imported" : "the import failed");
          expect(
            first.replies.filter(terminal).map((m) => [m.seq, lossAnswer(m)]),
            "every stopped request must be answered as a loss, never cancelled",
          ).toEqual(
            Array.from({ length: seq }, (_, n) => [
              n + 1,
              "error SessionLostError MINNOW_SESSION_LOST effect none",
            ]),
          );
          if (!c.succeeds && seq >= 13) reach.reach("12 or more queued losses before abort");
          if (c.succeeds && seq === 6) reach.reach("six losses before install");
          reach.reach(c.kind);
          reach.reach(c.at);
          if (c.succeeds) {
            await until(() => first.replies.some((m) => m.t === "databaseReplaced"));
            const installed = c.resend === "on the same owner" ? cur : await owner.restart();
            const reader = await installed.connect();
            expect((await reader.query("SELECT id, v FROM t")).rows()).toEqual([[100, 100]]);
            expect((await reader.query("SELECT count(*) FROM h")).rows()).toEqual([[0]]);
            expect(
              installed.path.writePath.ledger.checkpoint().find((entry) => entry.clientId === id)
                ?.outcomes ?? [],
              "the old database's loss records must not reach the snapshot",
            ).toEqual([]);
            reach.reach(`successful import ${c.resend}`);
            return;
          }
          await until(() => first.replies.some((m) => m.t === "connectionReset"));
          const server =
            c.resend === "on the same owner" ? cur.server : (await owner.restart()).server;
          const resender = raw(server, id, 2);
          resender.deliver({ ...request, retry: true, generation: 2 });
          expect(lossAnswer(await resender.reply(seq)), "the first answer, recorded").toBe(
            "error RecordedFailureError MINNOW_SESSION_LOST",
          );
          resender.deliver({ ...request, retry: true, generation: 2 });
          await until(() => resender.replies.filter((m) => final(m)).length === 2);
          expect(
            lossAnswer(resender.replies.filter((m) => final(m))[1]),
            "its duplicate's answer",
          ).toBe("error RecordedFailureError MINNOW_SESSION_LOST");
          const reader = await owner.current.connect();
          const rows = (await reader.query("SELECT id, v FROM t ORDER BY id")).rows();
          expect(
            rows.map((row) => row.map(String)),
            "t as it stood before the drain",
          ).toEqual([["1", "0"]]);
          expect((await reader.query("SELECT count(*) FROM h")).rows(), "h").toEqual([[0]]);
          const u = await reader.query("SELECT count(*) FROM u").then(
            () => "created",
            () => "absent",
          );
          expect(u, "never run, so u was never created").toBe("absent");
          reach.reach(`resent ${c.resend}`);
        } finally {
          await owner.close();
        }
      }),
      {
        seed,
        numRuns: 40,
        // The #91 r7 review's P-D1 (both resends) and P-D2.
        examples: [
          [
            {
              kind: "write with an effect",
              at: "running",
              resend: "on the same owner",
              succeeds: false,
              queued: 1,
            },
          ],
          [
            {
              kind: "write with an effect",
              at: "running",
              resend: "after an owner restart",
              succeeds: false,
              queued: 1,
            },
          ],
          [
            {
              kind: "write with an effect",
              at: "queued behind a lost run",
              resend: "on the same owner",
              succeeds: false,
              queued: 12,
            },
          ],
          [
            {
              kind: "write with an effect",
              at: "queued behind a lost run",
              resend: "after an owner restart",
              succeeds: true,
              queued: 5,
            },
          ],
        ],
      },
    );
    reach.assertReached();
  });

// An earlier outcome has priority over the scheduling of a later delivery. This also covers
// bypass: a read that never started because it was cancelled must not start beside a writer.
for (const seed of seedsFor("next-import-drain-duplicate", [0xd1e1, 0xd1e2]))
  it(`a stopped delivery cannot change the first answer (seed ${String(seed)})`, async () => {
    const reach = createReach("import drain duplicate", IMPORT_DRAIN_DUPLICATE_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...IMPORT_DRAIN_DUPLICATE_REACH),
        fc.integer({ min: 3, max: 1000 }),
        fc.boolean(),
        async (shape, value, restart) => {
          reach.beginHistory();
          const owner = await snapshotOwner("OPFS", "import-drain-duplicate");
          try {
            const { server } = owner.current;
            const holder = await owner.current.connect();
            await holder.query("CREATE TABLE t (v INT PRIMARY KEY)");
            await holder.query("CREATE TABLE h (v INT)");
            const id = "c".repeat(32);
            const first = raw(server, id);
            const terminal = (client: typeof first) =>
              client.replies.filter((m) => (m.t === "done" || m.t === "error") && m.seq === 2);
            const holdTurn = async () => {
              await holder.query("BEGIN");
              await holder.query("INSERT INTO h VALUES (0)");
            };
            if (shape === "cancelled read delivered beside a writer") {
              await holdTurn();
              first.deliver(first.statement(1, "CREATE TABLE x (v INT)"));
              const read = first.statement(2, "SELECT v FROM t", [], { queryOnly: true });
              first.deliver(read);
              first.deliver({ t: "cancel", target: 2, close: false });
              await holder.query("COMMIT");
              const cancelled = lossAnswer(await first.reply(2));
              expect(cancelled).toMatch(/CancelledError/u);
              await holdTurn();
              first.deliver(first.statement(3, "INSERT INTO h VALUES (1)"));
              first.deliver(read);
              await until(() => terminal(first).length === 2);
              expect(
                lossAnswer(terminal(first)[1]),
                "the read bypass cannot run a cancelled delivery",
              ).toBe(cancelled);
              await holder.query("COMMIT");
              await first.reply(3);
            } else if (shape === "waiting duplicate whose original is drained") {
              const read = first.statement(
                2,
                "SELECT g FROM generate_series(1, $1) AS s(g)",
                [20_000 + value],
                {
                  result: { windowBytes: 16 * 1024, frameRows: null, wantRows: true },
                },
              );
              first.deliver(read);
              await until(() => server.inFlight.has(`${id}:2`));
              const running = server.asynchronous;
              // A second session can reach admission while the first session's stream is open.
              first.deliver({ ...read, session: 1 });
              expect(server.asynchronous, "only the original started").toBe(running);
              expect(terminal(first), "the live duplicate waits for its original").toEqual([]);
              const importer = await owner.current.connect();
              const opened = await importer.send({ t: "admin", op: "snapshotImportOpen", args: [] })
                .promise;
              if (typeof opened.value !== "string") throw new Error("No snapshot import handle");
              const answers = terminal(first).map(lossAnswer);
              await importer.send({ t: "admin", op: "snapshotImportAbort", args: [opened.value] })
                .promise;
              // At open, the old execution has drained. No timeout is needed to detect a waiter
              // left without an answer, and the drained query must not record a terminal result.
              expect(answers, "the original and waiter answered by the end of the drain").toEqual([
                "error SessionLostError MINNOW_SESSION_LOST effect none",
                "error SessionLostError MINNOW_SESSION_LOST effect unknown",
              ]);
              const reopened = restart ? await owner.restart() : owner.current;
              expect(reopened.path.writePath.ledger.recorded(id, 2)).toBeUndefined();
              const retry = raw(reopened.server, id, 2);
              retry.deliver({
                ...read,
                retry: true,
                generation: 2,
                result: { ...read.result, wantRows: false },
              });
              expect(
                await retry.reply(2),
                "the waiter wrote no failure to be replayed",
              ).toMatchObject({
                t: "done",
                summary: { replayed: false },
              });
            } else {
              const write = first.statement(2, "INSERT INTO t VALUES ($1)", [value]);
              first.deliver(write);
              expect(lossAnswer(await first.reply(2))).toBe("done INSERT 1");
              const generation = shape === "committed duplicate on a new connection" ? 2 : 1;
              const queued = generation === 2 ? raw(server, id, 2) : first;
              await holdTurn();
              const repliesBefore = terminal(queued).length;
              queued.deliver(queued.statement(3, "INSERT INTO h VALUES (1)"));
              queued.deliver({ ...write, generation });
              if (shape === "committed duplicate cancelled while queued")
                queued.deliver({ t: "cancel", target: 2, close: false });
              expect(terminal(queued)).toHaveLength(repliesBefore);
              const importer = await owner.current.connect();
              const opened = await importer.send({ t: "admin", op: "snapshotImportOpen", args: [] })
                .promise;
              if (typeof opened.value !== "string") throw new Error("No snapshot import handle");
              await until(() => terminal(queued).length === repliesBefore + 1);
              const stopped = terminal(queued)[repliesBefore];
              await importer.send({ t: "admin", op: "snapshotImportAbort", args: [opened.value] })
                .promise;
              expect(
                lossAnswer(stopped),
                "a committed write's duplicate must replay the first answer",
              ).toBe("done INSERT 1");
              expect(stopped).toMatchObject({ t: "done", summary: { replayed: true } });
              const reopened = restart ? await owner.restart() : owner.current;
              const retry = raw(reopened.server, id, generation + 1);
              retry.deliver({ ...write, generation: generation + 1, retry: true });
              expect(
                lossAnswer(await retry.reply(2)),
                "the drain did not overwrite the recorded commit",
              ).toBe("done INSERT 1");
              const reader = await reopened.connect();
              expect((await reader.query("SELECT v FROM t")).rows()).toEqual([[value]]);
              expect((await reader.query("SELECT v FROM h")).rows()).toEqual([]);
            }
            reach.reach(shape);
          } finally {
            await owner.close();
          }
        },
      ),
      { seed, numRuns: 32 },
    );
    reach.assertReached();
  });

// #91 REQUIRED BEFORE MERGE (#93 r8 and #91 r10): an import's drain stopped this delivery only.
// A resend gets the original answer if it was recorded, otherwise effect unknown and no record.
for (const seed of seedsFor("next-import-drain-resend", [0xd1f1, 0xd1f2]))
  it(`a drained resend gets the first answer or effect unknown during import (seed ${String(seed)})`, async () => {
    const reach = createReach("import drain resend", IMPORT_DRAIN_RESEND_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.tuple(fc.boolean(), fc.boolean(), fc.boolean()),
        fc.integer(),
        async ([recorded, returning, queue], v) => {
          reach.beginHistory();
          // A recorded resend has no execution to interrupt; hold it in the queue until drain.
          const queued = recorded || queue;
          const db = await snapshotOwner("OPFS", "import-drain-resend");
          try {
            const { server } = db.current;
            const holder = await db.current.connect();
            await holder.query("CREATE TABLE t (v INT)");
            await holder.query("CREATE TABLE h (v INT)");
            const id = "d".repeat(32);
            const first = raw(server, id, 1);
            const request = first.statement(
              1,
              `INSERT INTO t VALUES ($1)${returning ? " RETURNING v" : ""}`,
              [v],
            );
            if (recorded) {
              first.deliver(request);
              expect(plainAnswer(await first.reply(1)), "first delivery committed").toBe(
                "done INSERT 1",
              );
            }
            const resend = raw(server, id, 2);
            await holder.query("BEGIN");
            await holder.query("INSERT INTO h VALUES (0)");
            const running = server.asynchronous;
            // The retry waits either behind this write in session 0 or on the holder's turn itself.
            if (queued) resend.deliver(resend.statement(2, "INSERT INTO h VALUES (1)"));
            resend.deliver({ ...request, retry: true, generation: 2 });
            expect(server.asynchronous, "only the first request started").toBe(running + 1);
            expect(
              resend.replies.map((m) => m.t),
              "no answer before the drain",
            ).toEqual(["welcome"]);

            const importer = await db.current.connect();
            const opened = await importer.send({ t: "admin", op: "snapshotImportOpen", args: [] })
              .promise;
            if (typeof opened.value !== "string") throw new Error("No snapshot import handle");
            const answer = await resend.reply(1);
            expect(lossAnswer(answer)).toBe(
              !recorded
                ? "error SessionLostError MINNOW_SESSION_LOST effect unknown"
                : returning
                  ? "error CommittedWithoutResultError MINNOW_COMMITTED_WITHOUT_RESULT"
                  : "done INSERT 1",
            );
            if (answer.t === "done") expect(answer.summary.replayed).toBe(true);
            await importer.send({ t: "admin", op: "snapshotImportAbort", args: [opened.value] })
              .promise;
            const fresh = await db.current.connect();
            expect((await fresh.query("SELECT v FROM t")).rows()).toEqual(recorded ? [[v]] : []);
            expect((await fresh.query("SELECT v FROM h")).rows()).toEqual([]);
            if (!queued) {
              const reopened = await db.restart();
              expect(reopened.path.writePath.ledger.recorded(id, 1)).toBeUndefined();
              const retry = raw(reopened.server, id, 3);
              retry.deliver({ ...request, retry: true, generation: 3 });
              expect(await retry.reply(1)).toMatchObject({
                t: "done",
                summary: { replayed: false },
              });
              const reader = await reopened.connect();
              expect((await reader.query("SELECT v FROM t")).rows()).toEqual([[v]]);
              reach.reach("running resend can run again after abort and restart");
            } else {
              reach.reach(
                `${recorded ? "recorded" : "unrecorded"} write${returning ? " with RETURNING" : ""}`,
              );
            }
          } finally {
            await db.close();
          }
        },
      ),
      { seed, numRuns: 32 },
    );
    reach.assertReached();
  });

/**
 * The #91 r7 review's P-S1: the idle-result sweep loses a query streaming inside a transaction
 * on an open connection, and answers SessionLostError. That answer is recorded: the query
 * delivered again gets it, in the failed transaction and in a later one (lead's #91 r8 ruling 4;
 * before, the redelivery ran and answered 25P02, then recorded that).
 */
it("a query the idle-result sweep loses inside a transaction keeps that answer", async () => {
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
  const server = new OwnerServer(engine, {
    ownerId: "swept",
    epoch: 1,
    build: "test",
    abandonedStreamMs: 100,
  });
  const client = new ProtocolClient();
  const { port1, port2 } = new MessageChannel();
  server.accept(port1);
  await client.connect(port2);
  try {
    await client.query("CREATE TABLE long (id INT)");
    await client.query("INSERT INTO long SELECT g FROM generate_series(1, 20000) AS s(g)");
    const r = raw(server, "f".repeat(32), 1);
    r.deliver(r.statement(1, "BEGIN"));
    await r.reply(1);
    const select = r.statement(2, "SELECT id FROM long", [], {
      result: { windowBytes: 16 * 1024, frameRows: null, wantRows: true },
    });
    r.deliver(select);
    expect(lossAnswer(await r.reply(2)), "swept").toBe(
      "error SessionLostError MINNOW_SESSION_LOST effect none",
    );
    const answers = () =>
      r.replies.filter((m) => "seq" in m && m.seq === 2 && (m.t === "done" || m.t === "error"));
    r.deliver(select);
    await until(() => answers().length === 2);
    expect(lossAnswer(answers()[1]), "delivered again in the failed transaction").toBe(
      "error RecordedFailureError MINNOW_SESSION_LOST",
    );
    r.deliver(r.statement(3, "ROLLBACK"));
    await r.reply(3);
    r.deliver(r.statement(4, "BEGIN"));
    await r.reply(4);
    r.deliver({ ...select, result: { windowBytes: 1 << 24, frameRows: null, wantRows: true } });
    await until(() => answers().length === 3);
    expect(lossAnswer(answers()[2]), "delivered again in a later transaction").toBe(
      "error RecordedFailureError MINNOW_SESSION_LOST",
    );
  } finally {
    client.close();
    const stop = server.quiesce("closing");
    await stop.drained;
    stop.finish();
    port1.close();
    port2.close();
    await engine.close();
    await h.close();
  }
});

/**
 * One request of a session's sequence, and whether the client cancels it while it waits or the
 * link delivers it again. A BEGIN on session 0 may go by prepared handle, with no text
 * (`ProtocolClient.execute`; #91 r6 review P-G4).
 */
const stepArb = fc.record({
  op: fc.constantFrom("BEGIN" as const, "INSERT" as const, "COMMIT" as const, "ROLLBACK" as const),
  cancelled: fc.boolean(),
  again: fc.boolean(),
  byHandle: fc.boolean(),
});
type Step = typeof stepArb extends fc.Arbitrary<infer T> ? T : never;
const isEnd = (step: Step) => step.op === "COMMIT" || step.op === "ROLLBACK";

const sequenceArb = fc.record({
  via: fc.constantFrom("SQL" as const, "session requests" as const),
  /** The session before the held requests: idle, or in a transaction that may have written. */
  before: fc.constantFrom("idle" as const, "open" as const, "open and wrote" as const),
  /** Requests issued while an unread result holds the session: they reach the owner pipelined. */
  held: fc.array(stepArb, { minLength: 1, maxLength: 7 }),
  duplicate: fc.constantFrom("plain" as const, "retry" as const),
  /** The client's own end, after the duplicates. */
  last: fc.constantFrom("COMMIT" as const, "ROLLBACK" as const),
});
type Sequence = typeof sequenceArb extends fc.Arbitrary<infer T> ? T : never;

/**
 * What PostgreSQL does with the requests that were not cancelled (a cancelled request never ran):
 * BEGIN inside a transaction, and COMMIT or ROLLBACK outside one, are warnings that change
 * nothing; a COMMIT commits the rows of the transaction it is sent in and a ROLLBACK drops them;
 * an INSERT outside a transaction commits at once. A `begin` session request inside a transaction
 * is refused and changes nothing (owner/compose.ts `begin`). Held INSERT i writes id i + 1, the
 * one before the hold 1000.
 */
function shadow(c: Sequence): { answers: string[]; last: string; rows: number[][] } {
  let open = c.before !== "idle";
  let pending = c.before === "open and wrote" ? [1000] : [];
  const rows: number[] = [];
  const apply = (op: Step["op"], id: number): string => {
    if (op === "BEGIN") {
      if (open) return c.via === "SQL" ? "BEGIN" : "TypeError";
      open = true;
      return "BEGIN";
    }
    if (op === "INSERT") {
      if (open) pending.push(id);
      else rows.push(id);
      return "INSERT";
    }
    if (open && op === "COMMIT") rows.push(...pending);
    pending = [];
    open = false;
    return op;
  };
  const answers = c.held.map((step, i) => (step.cancelled ? "AbortError" : apply(step.op, i + 1)));
  const last = apply(c.last, -1);
  return { answers, last, rows: rows.sort((a, b) => a - b).map((id) => [id]) };
}

/** The shapes of the #91 r6 review that a sequence has, for reach. */
function sequenceShapes(c: Sequence): Array<(typeof TRANSACTION_END_SEQUENCE_REACH)[number]> {
  const shapes: Array<(typeof TRANSACTION_END_SEQUENCE_REACH)[number]> = [];
  let endSinceBegin = false;
  let begun = c.before !== "idle";
  // 0: none; 1: an end was cancelled; 2: then an end ran.
  let cancelledThenRan = 0;
  for (const step of c.held) {
    if (step.op === "BEGIN") {
      if (step.cancelled) {
        shapes.push("a BEGIN cancelled");
        if (step.byHandle && c.via === "SQL") shapes.push("a BEGIN by prepared handle cancelled");
      } else {
        begun = true;
        endSinceBegin = false;
      }
    }
    if (!isEnd(step)) continue;
    if (step.cancelled) {
      shapes.push("an end cancelled");
      if (cancelledThenRan === 2) shapes.push("two cancelled ends, an end ran between");
      cancelledThenRan = 1;
      continue;
    }
    if (cancelledThenRan === 1) cancelledThenRan = 2;
    if (!begun) shapes.push("a stray end before any BEGIN");
    if (endSinceBegin) shapes.push("a second end pipelined behind the first");
    endSinceBegin = true;
  }
  // Ends that ran and were delivered again (a cancelled request's duplicate is its own state).
  const resent = c.held.flatMap((step, i) =>
    isEnd(step) && !step.cancelled && step.again ? [i] : [],
  );
  const firstResent = resent[0];
  if (
    firstResent !== undefined &&
    c.held.slice(firstResent + 1).some((step) => step.op === "BEGIN" && !step.cancelled)
  )
    shapes.push("a duplicate after a later BEGIN");
  return shapes;
}

const plain = (op: Step["op"]): Step => ({ op, cancelled: false, again: false, byHandle: false });

/**
 * Law: the lead's #91 ruling (2026-12-02): COMMIT and ROLLBACK carry the identity of the
 * transaction they end, so one delivered again, named or not, never ends a different transaction
 * (protocol.ts "Exactly-once": a duplicate gets the original answer and changes nothing);
 * owner/errors.ts `CancelledError`: a request cancelled while it waits has no effect; PostgreSQL
 * ends only the transaction a COMMIT or ROLLBACK is sent in.
 * #91 r6 review: P1, a second end pipelined behind the first, or a stray end before any BEGIN,
 * went out unnamed, and its duplicate ended the session's later transaction; P2, a cancelled end
 * gave back the name of a transaction a later end had already ended, so the open transaction's
 * own COMMIT was refused; P2, a BEGIN by prepared handle cancelled while it waited was not named.
 * Oracle: `shadow` for every request's answer, the client's own end and the committed rows; a
 * duplicate's answer is its first answer.
 */
for (const seed of seedsFor("next-transaction-end-sequences", [0xd1c1, 0xd1c2]))
  it(`pipelined, cancelled and resent ends end only their own transaction (seed ${String(seed)})`, async () => {
    const reach = createReach("transaction end sequences", TRANSACTION_END_SEQUENCE_REACH);
    await fc.assert(
      fc.asyncProperty(sequenceArb, async (c) => {
        reach.beginHistory();
        const db = await setup();
        const link = tappedLink(db.server);
        const other = new ProtocolClient();
        try {
          await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
          await db.client.query("CREATE TABLE long (id INT)");
          await db.client.query(LONG);
          await other.connect(link.port);
          const sql = c.via === "SQL";
          const session = sql ? 0 : 1;
          const handle = sql ? (await other.prepare("BEGIN")).id : null;
          const answer = (promise: Promise<{ summary: { command: string } }>) =>
            promise.then(
              (result) => result.summary.command,
              (error: unknown) => (error as { name?: string }).name ?? String(error),
            );
          const issue = (step: Step, id: number, signal?: AbortSignal) => {
            const options = signal === undefined ? {} : { signal };
            if (step.op === "INSERT")
              return answer(
                other.query(`INSERT INTO t VALUES (${String(id)})`, [], { session, ...options }),
              );
            if (!sql)
              return answer(
                step.op === "BEGIN"
                  ? other.begin(session, false, options)
                  : step.op === "COMMIT"
                    ? other.commit(session, options)
                    : other.rollback(session, options),
              );
            if (step.op === "BEGIN" && step.byHandle && handle !== null)
              return answer(other.execute(handle, [], 0, -1, options));
            return answer(other.query(step.op, [], options));
          };
          if (c.before !== "idle") await issue(plain("BEGIN"), 0);
          if (c.before === "open and wrote") await issue(plain("INSERT"), 1000);
          // A result the client has not read holds the session: every request below reaches the
          // owner behind it, and a cancelled one is answered before it starts (owner/server.ts).
          const held = other.exportStream("SELECT * FROM long", [], {
            windowBytes: 16 * 1024,
            session,
          });
          const aborts: AbortController[] = [];
          const requests = new Set(["statement", "begin", "commit", "rollback"]);
          const issued = c.held.map((step, i) => {
            const abort = step.cancelled ? new AbortController() : null;
            if (abort !== null) aborts.push(abort);
            const mark = link.sent.length;
            const answered = issue(step, i + 1, abort?.signal);
            const message = link.sent.slice(mark).find((m) => requests.has(String(m.t)));
            return { step, answered, message };
          });
          expect(await settled(held.done), "the held statement still holds the session").toBe(
            false,
          );
          for (const abort of aborts) abort.abort();
          for await (const frame of held.frames) frame.release();
          expect((await held.done).command, "the held statement ran").toBe("SELECT");
          const model = shadow(c);
          const answers = await Promise.all(issued.map((x) => x.answered));
          expect(answers, "each held request's answer").toEqual(model.answers);
          // Each end that ran and each request answered cancelled before it started (any kind:
          // BEGIN, an end, an INSERT) marked `again` is delivered again on the same connection,
          // after every request issued behind it (#91 r7 review P1: a cancelled one then ran).
          const resent = issued.filter((x) => x.step.again && (x.step.cancelled || isEnd(x.step)));
          for (const { message } of resent) {
            if (message === undefined) throw new Error("the end was not posted when issued");
            link.again({ ...message, retry: c.duplicate === "retry" });
          }
          // Requests on a session are served in order: once a later one is answered, the
          // duplicates were. One the client already acknowledged is stale and gets no answer.
          await other.query("SELECT 1", [], { session });
          for (const { message } of resent) {
            const replies = link.received.filter(
              (m) => (m.t === "done" || m.t === "error") && m.seq === message?.seq,
            );
            expect(replies.length, "answered at most once more").toBeLessThanOrEqual(2);
            if (replies[1] !== undefined)
              expect(answered(replies[1]), "the duplicate's answer").toBe(answered(replies[0]));
          }
          for (const { step, message } of resent) {
            const replies = link.received.filter(
              (m) => (m.t === "done" || m.t === "error") && m.seq === message?.seq,
            );
            if (!step.cancelled)
              reach.reach(
                message?.transaction === undefined
                  ? "duplicate of an unnamed end"
                  : "duplicate of a named end",
              );
            else if (replies[1] !== undefined)
              reach.reach(
                step.op === "BEGIN"
                  ? "duplicate of a cancelled BEGIN, answered"
                  : step.op === "INSERT"
                    ? "duplicate of a cancelled INSERT, answered"
                    : "duplicate of a cancelled end, answered",
              );
          }
          expect(await issue(plain(c.last), -1), "the client's own end").toBe(model.last);
          const rows = (await db.client.query("SELECT id FROM t ORDER BY id")).rows();
          expect(rows, "the rows PostgreSQL commits").toEqual(model.rows);
          for (const shape of sequenceShapes(c)) reach.reach(shape);
          reach.reach(`via ${c.via}`);
          reach.reach(`before: ${c.before}`);
          reach.reach(`duplicate ${c.duplicate}`);
          reach.reach(`own end ${c.last}`);
          reach.reach(model.rows.length > 0 ? "rows committed" : "nothing committed");
        } finally {
          other.close();
          link.close();
          await db.close();
        }
      }),
      {
        seed,
        numRuns: 120,
        examples: [
          // #91 r6 review P-U1: a second COMMIT pipelined behind the first, delivered again after
          // a later BEGIN, then that transaction's own ROLLBACK.
          [
            {
              via: "SQL",
              before: "open and wrote",
              held: [
                plain("COMMIT"),
                { ...plain("COMMIT"), again: true },
                plain("BEGIN"),
                plain("INSERT"),
              ],
              duplicate: "plain",
              last: "ROLLBACK",
            },
          ],
          // P-U2: a stray ROLLBACK, a BEGIN behind it, the ROLLBACK again, then COMMIT.
          [
            {
              via: "session requests",
              before: "idle",
              held: [{ ...plain("ROLLBACK"), again: true }, plain("BEGIN"), plain("INSERT")],
              duplicate: "plain",
              last: "COMMIT",
            },
          ],
          // P-G5: two cancelled COMMITs with a COMMIT that ran between them.
          [
            {
              via: "SQL",
              before: "open and wrote",
              held: [
                { ...plain("COMMIT"), cancelled: true },
                plain("BEGIN"),
                plain("COMMIT"),
                plain("BEGIN"),
                plain("INSERT"),
                { ...plain("COMMIT"), cancelled: true },
              ],
              duplicate: "plain",
              last: "COMMIT",
            },
          ],
          // P-G4: a BEGIN by prepared handle cancelled while it waits inside a transaction.
          [
            {
              via: "SQL",
              before: "open and wrote",
              held: [{ ...plain("BEGIN"), cancelled: true, byHandle: true }],
              duplicate: "plain",
              last: "COMMIT",
            },
          ],
        ],
      },
    );
    reach.assertReached();
  });

for (const via of ["SQL", "session requests", "prepared handle"] as const)
  it(`a BEGIN cancelled while it waits inside a transaction leaves its COMMIT committing it (${via})`, async () => {
    // #91 r5 review P-G: the transaction's COMMIT answered TransactionEndedError, its 60,000 rows
    // stayed uncommitted, and it kept the writer turn (another connection's INSERT waited).
    // #91 r6 review P-G4: the same by prepared handle, which `ProtocolClient.execute` sends
    // without its text.
    const db = await setup();
    const channel = new MessageChannel();
    db.server.accept(channel.port1);
    const client = new ProtocolClient();
    try {
      await client.connect(channel.port2);
      await client.query("CREATE TABLE t (id INT PRIMARY KEY)");
      const session = via === "session requests" ? 1 : 0;
      const handle = via === "prepared handle" ? (await client.prepare("BEGIN")).id : null;
      await (session === 0 ? client.query("BEGIN") : client.begin(session));
      await client.query("INSERT INTO t SELECT g FROM generate_series(1, 60000) AS s(g)", [], {
        session,
      });
      // A result the client has not read holds the session: the BEGIN waits behind it.
      const held = client.exportStream("SELECT * FROM t", [], { windowBytes: 16 * 1024, session });
      const abort = new AbortController();
      const nested = (
        handle !== null
          ? client.execute(handle, [], session, -1, { signal: abort.signal })
          : via === "SQL"
            ? client.query("BEGIN", [], { session, signal: abort.signal })
            : client.begin(session, false, { signal: abort.signal })
      ).then(
        () => "ran",
        (error: unknown) => (error as { name?: string }).name,
      );
      expect(await settled(held.done), "the held statement still holds the session").toBe(false);
      abort.abort();
      for await (const frame of held.frames) frame.release();
      await held.done;
      expect(await nested, "cancelled while it waited").toBe("AbortError");
      const committed = await (session === 0 ? client.query("COMMIT") : client.commit(session));
      expect(committed.summary.command).toBe("COMMIT");
      expect((await db.client.query("SELECT count(*) FROM t")).rows()).toEqual([[60000]]);
      // The writer turn is free: another connection writes at once.
      await db.client.query("INSERT INTO t VALUES (-1)");
    } finally {
      client.close();
      channel.port1.close();
      channel.port2.close();
      await db.close();
    }
  });

it("a new end naming an ended transaction is refused, never answered with that end's answer", async () => {
  // #91 r4 review (P1, P-F): when the client and the owner classified a statement differently,
  // a new COMMIT named the transaction an earlier COMMIT had ended, and the owner answered it
  // with that COMMIT's answer (`replayed: true`) while its own transaction stayed open. Law:
  // protocol.ts "Exactly-once": only a duplicate gets the original answer; PostgreSQL commits
  // the transaction a COMMIT is sent in.
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
    const c = raw(db.server);
    c.deliver(c.statement(1, "BEGIN", [], { resendable: false }));
    c.deliver(c.statement(2, "INSERT INTO t VALUES (1)"));
    c.deliver(c.statement(3, "COMMIT", [], { resendable: false, transaction: 1 }));
    expect(await c.reply(3)).toMatchObject({ t: "done", summary: { command: "COMMIT" } });
    c.deliver(c.statement(4, "BEGIN", [], { resendable: false }));
    c.deliver(c.statement(5, "INSERT INTO t VALUES (2)"));
    c.deliver(c.statement(6, "COMMIT", [], { resendable: false, transaction: 1 }));
    expect(await c.reply(6), "a new end, not the old one's answer").toMatchObject({
      t: "error",
      error: { name: TransactionEndedError.name },
    });
    c.deliver(c.statement(7, "COMMIT", [], { resendable: false, transaction: 4 }));
    expect(await c.reply(7)).toMatchObject({ t: "done", summary: { command: "COMMIT" } });
    expect((await db.client.query("SELECT id FROM t ORDER BY id")).rows()).toEqual([[1], [2]]);
  } finally {
    await db.close();
  }
});

it("an end naming a transaction the owner does not know leaves the open one alone", async () => {
  // The owner keeps a bounded memory of ended transactions' answers: past it (here, a name it
  // never saw), an end with another transaction open is refused, never applied to that one.
  const db = await setup();
  try {
    await db.client.query("CREATE TABLE t (id INT PRIMARY KEY)");
    const c = raw(db.server);
    c.deliver(c.statement(1, "BEGIN", [], { resendable: false }));
    c.deliver(c.statement(2, "INSERT INTO t VALUES (2)"));
    c.deliver(c.statement(3, "COMMIT", [], { resendable: false, transaction: 2 }));
    expect(await c.reply(3)).toMatchObject({
      t: "error",
      error: { name: TransactionEndedError.name },
    });
    c.deliver(c.statement(4, "COMMIT", [], { resendable: false, transaction: 1 }));
    expect(await c.reply(4)).toMatchObject({ t: "done", summary: { command: "COMMIT" } });
    expect((await db.client.query("SELECT id FROM t")).rows()).toEqual([[2]]);
  } finally {
    await db.close();
  }
});
