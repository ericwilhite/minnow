/**
 * `MemoryGovernor.servableNow` beside a writer whose turn the statement holds is exact.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, next/memory/README.md): what a statement can never be
 * served while it waits is the usable capacity less what it and its writer keep held however
 * long it waits. The writer keeps its floors and its live memtables' rows
 * (`WriteCredits.retainedWhileOpen`). Everything finite is left out: an older snapshot's
 * metadata and run readers, a dropped table's state, a frozen memtable a flush frees.
 *
 * Both sides, with a writable statement holding the turn:
 * - the computed `s` is served once the finite holders release (an overcount of what stays
 *   would leave this waiting forever: a hang);
 * - `s + 1` is never served (an undercount would let it through: the check would refuse
 *   requests that fit, an over-refusal).
 * The review repro (Astra, #51): 700 rows, a snapshot pinning the table's index, the table
 * dropped. The snapshot's state must count as releasable.
 *
 * A keyed delete committed before the statement leaves FTS mutation records on the writer's
 * metadata account until a publication covers them, and none runs while the statement holds the
 * turn: they stay. Counted as finite, `s` waited forever (Fable High, final triad review: a bulk
 * UPDATE's row read hung beside its own writer; testing/bulk-update-writer-row-read.test.ts).
 *
 * Three more holdings of the same class (Fable High, class review), each its own dimension:
 * - an earlier write in the statement's own transaction: its rollback pin stays on the writer's
 *   metadata account until the transaction ends (`WritePathImpl.#stayingMetadataBytes` counts
 *   every allocation it cannot show returns);
 * - `checkIntegrity` first: the audit grows the storage space's startup budget, a spillable
 *   grant, and leaves idle credit there; a reclaim request returns it (`returnIdleOnReclaim`);
 * - an open live query: its feed listener cell lies on the writer's metadata account and is
 *   registered as the live runtime's lifetime holding (counted once: the writer leaves it out),
 *   and its per-subscription records lie in a cache nothing evicts. Two ways:
 *   - records no figure names (any outside holder the governor cannot see): the order counts them
 *     as finite: released, `s` is served; kept, the write path's wait for `s` beside them
 *     (`WritePathImpl.#admitBeside`) is refused 53200, deterministic, at once (its no-progress
 *     backstop), also beside a reader queued behind it that holds nothing (Astra High P1: a second
 *     client's read turned the backstop off), and served once they go (no refusal beside a holder
 *     that does release);
 *   - records the cache reports as pinned (`EvictableCache.pinnedBytes`, as the live runtime
 *     does): the order counts them as staying, so what it says is servable beside them is served,
 *     and one byte more is refused by the order itself, transient (`overCap` false: Astra High P2,
 *     the records go when the subscription closes).
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, SERVABLE_BESIDE_WRITER_REACH } from "../../testing/reach.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rules,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import type { WritePathImpl } from "../write/engine.js";
import type { Statement } from "../access/modify.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { locators } from "../write/test-support.js";
import { CHANGE_LISTENER_BYTES } from "../access/changes.js";
import { classifyError } from "../owner/classify-error.js";

const CAP = 32 << 20;
const PENDING = Symbol("pending");
const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);

interface Spec {
  readonly rows: number;
  readonly indexed: boolean;
  readonly drop: boolean;
}

/** Wide text rows written last, one per statement: they stay live, or (with small memtables)
 * freeze one, whose flush may be held before it publishes while the statement waits. */
interface Wide {
  readonly bytes: number;
  readonly rows: number;
  readonly holdFlush: boolean;
  /** Flushes run on the memory store; on the simulated disk they wait for durability. */
  readonly store?: "sim" | "memory";
}

/** What the statement's transaction and the owner did before it (each a dimension). */
interface Before {
  /** A live query stays open: its feed listener and its per-subscription records. */
  readonly live: boolean;
  /** An earlier write in the statement's own transaction. */
  readonly earlier: boolean;
  /** `checkIntegrity` ran before the statement. */
  readonly integrity: boolean;
}
const NOTHING_BEFORE: Before = { live: false, earlier: false, integrity: false };
/** A live subscription's records in the live runtime's cache (Fable's repro: 19,442 B). */
const LIVE_RECORDS = 19_442;

const FREE = { allocate: () => true, free: () => undefined };

/** The locator of the row keyed `id` in `table` (its primary key). */
async function locate(statement: Statement, table: number, id: number): Promise<number> {
  const keys = new KeyBatch(FREE);
  try {
    encodeKeyBatch(
      "equality",
      [{ vector: ints([id]), direction: "asc", nulls: "first" }],
      { length: 1, selection: null },
      keys,
    );
    const out = { probes: new Int32Array(2), locators: new Float64Array(2), count: 0 };
    await statement.view
      .index(table, statement.view.catalog.table(table)?.primaryKey ?? 0)
      .probe(keys, out);
    expect(out.count).toBe(1);
    return out.locators[0] ?? 0;
  } finally {
    keys.close();
  }
}

async function scenario(
  tables: readonly Spec[],
  memtableRows: number,
  holdSnapshot: boolean,
  reach: ReturnType<typeof createReach>,
  wide: Wide = { bytes: 0, rows: 0, holdFlush: false },
  /** A keyed delete in a table of its own, committed before the wide rows. */
  mutated = false,
  before: Before = NOTHING_BEFORE,
): Promise<void> {
  let hold = false;
  let heldFlushes = 0;
  let resume: (() => void) | null = null;
  const h = new Harness("strict", wide.store ?? "sim", memtableRows, undefined, {
    beforeFlushPublish: () => {
      if (!hold) return Promise.resolve();
      heldFlushes++;
      return new Promise<void>((resolve) => {
        resume = resolve;
      });
    },
  });
  const governor = new Governor(CAP);
  Object.defineProperty(h, "governor", { value: governor });
  const path: WritePathImpl = await h.open();
  let snapshot: ReturnType<WritePathImpl["pin"]> | null = null;
  // The live query's parts (`before.live`), undone at the end.
  const undo: Array<() => void> = [];
  try {
    for (const [k, spec] of tables.entries()) {
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(
                `t${String(k)}`,
                [column("id", INT, false), column("v", INT)],
                spec.indexed ? {} : { primaryKey: null },
              ),
            })
          ).id ?? 0;
      });
      const ids = Array.from({ length: spec.rows }, (_, i) => i);
      await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), ints(ids)), null));
      await path.quiesce();
      if (spec.drop) {
        if (holdSnapshot && snapshot === null) {
          snapshot = path.pin();
          if (spec.indexed)
            await snapshot
              .index(t, path.catalog.table(t)?.primaryKey ?? 0)
              .collect({ lower: null, upper: null });
        }
        await autocommit(path, (s) => s.changeCatalog({ kind: "dropTable", tableId: t }));
        await path.quiesce();
        reach.reach(snapshot !== null ? "table dropped under a snapshot" : "table dropped");
      }
    }
    if (mutated) {
      let m = 0;
      await autocommit(path, async (s) => {
        m =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("mutated", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
      });
      await autocommit(path, (s) => s.table(m).insert(batch(ints([0, 1]), ints([0, 1])), null));
      await autocommit(path, async (s) =>
        s.table(m).delete(batch(locators([await locate(s, m, 0)], m)), null),
      );
    }
    if (wide.rows > 0) {
      let w = 0;
      await autocommit(path, async (s) => {
        w =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("wide", [column("id", INT, false), column("v", TEXT)]),
            })
          ).id ?? 0;
      });
      await path.quiesce();
      hold = wide.holdFlush;
      for (let id = 0; id < wide.rows; id++) {
        const insert = autocommit(path, (s) =>
          s.table(w).insert(batch(ints([id]), texts(["w".repeat(wide.bytes)])), null),
        ).then(
          () => null,
          (error: unknown) => error,
        );
        // Under memory pressure an insert relieves the memtable by waiting for the flush: let a
        // held flush go then (this history then holds none).
        let refused = await within(insert, 1_000);
        if (refused === PENDING) {
          hold = false;
          (resume as (() => void) | null)?.();
          refused = await insert;
        }
        // A setup that does not fit at this cap stops here (typed): the laws hold for any state.
        if (refused !== null) {
          expect(refused).toMatchObject({ sqlState: "53200" });
          break;
        }
      }
      for (let i = 0; i < 100 && hold && heldFlushes === 0 && wide.rows >= memtableRows; i++)
        await new Promise((resolve) => setTimeout(resolve, 5));
      if (hold && heldFlushes > 0) reach.reach("frozen rows under a held flush");
      else {
        // No flush is held: quiescing must not hold the flush it may start.
        hold = false;
        await path.quiesce();
      }
      if (wide.rows < memtableRows && wide.bytes >= 1 << 20) reach.reach("wide live rows");
    }
    if (memtableRows > 700) reach.reach("live memtable rows");
    let earlierTable = 0;
    if (before.earlier)
      await autocommit(path, async (s) => {
        earlierTable =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("earlier", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
      });
    if (before.integrity) {
      expect((await path.checkIntegrity()).ok).toBe(true);
      reach.reach("checkIntegrity before the statement");
    }
    // The live query, as the live runtime holds it (live/runtime.ts): a feed listener cell on the
    // writer's metadata account, registered with the runtime's lifetime holding, and its
    // per-subscription records in a cache of its own that nothing evicts.
    let records: ReturnType<Governor["registerCache"]> | null = null;
    let recordsHeld = 0;
    // Whether the cache reports its records as pinned (`EvictableCache.pinnedBytes`, as the live
    // runtime does), or names nothing (an outside holder no figure covers: the backstop's case).
    let reportPinned = false;
    if (before.live) {
      undo.push(path.changes.observe(() => undefined));
      undo.push(governor.registerPermanent(() => CHANGE_LISTENER_BYTES, "live runtime"));
      const cache = governor.registerCache({
        label: "live query results",
        evictableBytes: 0,
        evict: () => 0,
        get pinnedBytes() {
          return reportPinned ? recordsHeld : 0;
        },
      });
      records = cache;
      expect(cache.charge(LIVE_RECORDS)).toBe(true);
      recordsHeld = LIVE_RECORDS;
      undo.push(() => {
        if (recordsHeld > 0) cache.release(recordsHeld);
        recordsHeld = 0;
        cache.unregister();
      });
    }
    const releaseRecords = () => {
      if (records !== null && recordsHeld > 0) records.release(recordsHeld);
      recordsHeld = 0;
    };
    // A writable statement holds the writer turn while its request waits. `begin` waits while
    // frozen memtables awaiting publication exceed their cap (engine.ts `begin`, ruling 6):
    // a held flush is let go then, as for the inserts above.
    const starting = path.begin();
    let tx = await within(starting, 1_000);
    if (tx === PENDING) {
      hold = false;
      (resume as (() => void) | null)?.();
      tx = await starting;
    }
    if (before.earlier) {
      // An earlier write in the same transaction: what it keeps stays until the transaction ends.
      const first = tx.statement({ rules });
      await first.table(earlierTable).insert(batch(ints([0]), ints([0])), null);
      await first.end();
    }
    const statement = tx.statement({ rules });
    try {
      const lent = statement.writerHoldings();
      if (lent === null) throw new Error("a writable statement holds the writer turn");
      const holdings = { grants: [], lent };
      const admit = (bytes: number) =>
        governor
          .admitGroup({
            label: "statement request",
            includesProgress: true,
            grants: [{ label: "statement request", minimumBytes: bytes, spillable: false }],
            holdings: () => holdings,
          })
          .then(
            (grants) => {
              for (const grant of grants) grant.close();
              return "served" as const;
            },
            (error: unknown) => error,
          );
      // While a flush of the writer's runs, its holdings are not yet known and count nothing.
      const early = governor.servableNow(holdings, true);
      const queued = admit(early);
      snapshot?.release();
      snapshot = null;
      // The live query's records are a finite holder in the order: its subscription may end.
      releaseRecords();
      hold = false;
      (resume as (() => void) | null)?.();
      // The writer's own work ends (the turn stays held): its holdings are now exactly known,
      // and the writer wakes the queue. Nothing else touches the governor before the check.
      await path.quiesce();
      // FTS mutation records no publication covered, or an earlier write's in the transaction:
      // they stay while the turn is held.
      if (path.stayingMetadataBytes > 0) {
        if (mutated) reach.reach("uncovered keyed-mutation records");
        if (before.earlier) reach.reach("an earlier write's metadata in the transaction");
      }
      const decided = await within(queued, 4_000);
      expect(decided, `${String(early)} bytes queued beside the writer's turn`).not.toBe(PENDING);
      const s = governor.servableNow(holdings, true);
      // Decided: served, or refused only when it exceeds what could ever be served.
      if (decided !== "served") {
        expect(decided).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
        expect(early).toBeGreaterThan(s);
        reach.reach("refused once the writer settled");
      }
      // Exact: `s` is served once the finite holders release (an overcount of what stays would
      // leave it waiting); one byte more is refused at once (an undercount would serve it).
      expect(await within(admit(s), 4_000), `the servable ${String(s)} bytes`).toBe("served");
      reach.reach("served exactly");
      const beyond = await within(admit(s + 1), 300);
      expect(beyond, `${String(s + 1)} bytes beside the writer's turn`).toMatchObject({
        name: "MemoryAdmissionError",
        sqlState: "53200",
      });
      reach.reach("one more byte refused");
      if (before.live && records !== null) {
        // The subscription stays: its records come back. The order still counts them as finite,
        // so the write path's wait for what it says is servable waits for bytes nothing running
        // will free: its backstop refuses it, deterministic, at once; never left waiting.
        expect(records.charge(LIVE_RECORDS)).toBe(true);
        recordsHeld = LIVE_RECORDS;
        const sb = governor.servableNow(holdings);
        const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const waits = () =>
          path
            .waitBeside(sb, () => holdings)
            .then(
              () => "served" as const,
              (error: unknown) => error,
            );
        const started = performance.now();
        const kept = await within(waits(), 4_000);
        expect(kept, `${String(sb)} bytes beside a subscription that stays`).not.toBe(PENDING);
        if (sb > free) {
          expect(kept).toMatchObject({
            name: "MemoryAdmissionError",
            sqlState: "53200",
            overCap: true,
          });
          expect(performance.now() - started).toBeLessThan(2_000);
          reach.reach("a wait nothing running frees refused");
          // The same wait beside readers queued behind it that hold nothing (a second client's
          // read step and its sizing admission): they free nothing while they wait, so the
          // backstop still refuses it, at once (Astra High P1: they turned it off, and the wait
          // and the readers waited for each other forever).
          const cancel = new AbortController();
          const freeBeside = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          const reader = await governor.admit({
            label: "queued reader",
            minimumBytes: 0,
            spillable: false,
          });
          const readStep = governor
            .makeRoom(
              reader as Parameters<Governor["makeRoom"]>[0],
              freeBeside + governor.reserveBytes + 1,
              cancel.signal,
            )
            .then(
              () => "served" as const,
              (error: unknown) => error,
            );
          const sizing = governor
            .admit({
              label: "queued sizing",
              minimumBytes: freeBeside + 1,
              spillable: false,
              signal: cancel.signal,
            })
            .then(
              (grant) => {
                grant.close();
                return "served" as const;
              },
              (error: unknown) => error,
            );
          for (let i = 0; i < 200; i++) {
            const queued = governor.queueLengths;
            if (queued.reads > 0 && queued.admissions > 0) break;
            await new Promise((resolve) => setTimeout(resolve, 1));
          }
          expect(
            { queued: governor.queueLengths, read: await within(readStep, 0) },
            "the readers wait",
          ).toMatchObject({ queued: { reads: 1, admissions: 1 }, read: PENDING });
          const besideStarted = performance.now();
          const besideReaders = await within(waits(), 4_000);
          expect(besideReaders, `${String(sb)} bytes beside queued readers`).toMatchObject({
            name: "MemoryAdmissionError",
            sqlState: "53200",
            overCap: true,
          });
          expect(performance.now() - besideStarted).toBeLessThan(2_000);
          cancel.abort(new Error("done"));
          expect(await readStep).not.toBe("served");
          expect(await sizing).not.toBe("served");
          reader.close();
          reach.reach("a wait refused beside queued readers");
        } else expect(kept).toBe("served");
        // The records reported as pinned (the live runtime's `pinnedBytes`): the order counts
        // them as staying. What it then says is servable is served; one byte more is refused by
        // the order itself (not the backstop's ticks), transient: they go when the subscription
        // closes, and the same request fits then.
        reportPinned = true;
        const sp = governor.servableNow(holdings);
        expect(sp).toBeLessThanOrEqual(sb - LIVE_RECORDS);
        const pinnedStarted = performance.now();
        const over = await within(
          path
            .waitBeside(sp + 1, () => holdings)
            .then(
              () => "served" as const,
              (error: unknown) => error,
            ),
          4_000,
        );
        expect(over, `${String(sp + 1)} bytes beside pinned records`).toMatchObject({
          name: "MemoryAdmissionError",
          sqlState: "53200",
          overCap: false,
        });
        expect(classifyError(over)).toMatchObject({ kind: "transient", retryable: true });
        expect(performance.now() - pinnedStarted).toBeLessThan(250);
        reach.reach("a wait only pinned records block refused transient");
        expect(
          await within(
            path
              .waitBeside(sp, () => holdings)
              .then(
                () => "served" as const,
                (error: unknown) => error,
              ),
            4_000,
          ),
          `the servable ${String(sp)} bytes beside pinned records`,
        ).toBe("served");
        reach.reach("served beside pinned records");
        reportPinned = false;
        // A holder that does release: the same wait, its records going while it waits, is served.
        const queuedBeside = waits();
        await new Promise((resolve) => setTimeout(resolve, 50));
        releaseRecords();
        expect(await within(queuedBeside, 4_000), `${String(sb)} bytes once released`).toBe(
          "served",
        );
        reach.reach("served once an outside holder released");
        // Beside running work (a statement's grant, quiet for longer than the backstop's ticks):
        // never refused; served once it finishes. It holds enough that the wait cannot fit.
        const freeNow = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const running = await governor.admit({
          label: "running statement",
          minimumBytes: Math.max(1, freeNow - sb + 1),
          spillable: false,
        });
        const besideRunning = waits();
        await new Promise((resolve) => setTimeout(resolve, 700));
        expect(await within(besideRunning, 0), "refused beside running work").toBe(PENDING);
        running.close();
        expect(await within(besideRunning, 4_000), `${String(sb)} bytes once it ran`).toBe(
          "served",
        );
        reach.reach("served once running work finished");
      }
    } finally {
      statement.rollback();
      tx.rollback();
    }
  } finally {
    hold = false;
    (resume as (() => void) | null)?.();
    snapshot?.release();
    for (const step of undo.reverse()) step();
    await h.close();
  }
}

it("counts a snapshot's state over a dropped table as releasable (review repro)", async () => {
  const reach = createReach("servable beside writer repro", [
    "table dropped under a snapshot",
    "served exactly",
    "one more byte refused",
  ]);
  reach.beginHistory();
  await scenario([{ rows: 700, indexed: true, drop: true }], 16, true, reach);
  reach.assertReached();
}, 60_000);

for (const seed of seedsFor("next-servable-beside-writer", [0x5c01, 0x5c02]))
  it(`is exact beside a writer whose turn the statement holds (seed ${String(seed)})`, async () => {
    const reach = createReach("servable beside writer", SERVABLE_BESIDE_WRITER_REACH);
    const previousStall = Governor.stallAfterMs;
    Governor.stallAfterMs = null;
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.record({
              rows: fc.constantFrom(1, 40, 700),
              indexed: fc.boolean(),
              drop: fc.boolean(),
            }),
            { minLength: 1, maxLength: 2 },
          ),
          fc.constantFrom(2, 16, 1 << 16),
          fc.boolean(),
          fc.record({
            bytes: fc.constantFrom(4096, 1 << 20, 2 << 20),
            rows: fc.constantFrom(0, 1, 2, 3, 4),
            holdFlush: fc.boolean(),
            store: fc.constantFrom("sim" as const, "memory" as const),
          }),
          fc.boolean(),
          fc.record({ live: fc.boolean(), earlier: fc.boolean(), integrity: fc.boolean() }),
          async (tables, memtableRows, holdSnapshot, wide, mutated, before) => {
            // Excluded, and said so: on the memory store, 700 rows in 2-row memtables leave
            // hundreds of frozen memtables whose flush needs more than this cap (the write path
            // refuses its own step with 53200, "complete grow write path metadata"). That is the
            // write path's limit at 32 MiB, not this law's. (On the simulated disk they stay
            // frozen: that history is kept.)
            fc.pre(
              wide.store !== "memory" ||
                memtableRows > 2 ||
                tables.every((table) => table.rows <= 40),
            );
            reach.beginHistory();
            await scenario(tables, memtableRows, holdSnapshot, reach, wide, mutated, before);
          },
        ),
        {
          seed,
          numRuns: 24,
          examples: [
            [
              [{ rows: 700, indexed: true, drop: true }],
              16,
              true,
              { bytes: 0, rows: 0, holdFlush: false },
              false,
              NOTHING_BEFORE,
            ],
            [
              [{ rows: 1, indexed: true, drop: false }],
              16,
              false,
              { bytes: 2 << 20, rows: 3, holdFlush: false },
              false,
              NOTHING_BEFORE,
            ],
            [
              [{ rows: 1, indexed: true, drop: false }],
              2,
              false,
              { bytes: 1 << 20, rows: 4, holdFlush: true, store: "memory" },
              false,
              NOTHING_BEFORE,
            ],
            // Merge credit grown above its minimum: it stays in full while the turn is held.
            [
              [
                { rows: 700, indexed: true, drop: false },
                { rows: 1, indexed: false, drop: false },
              ],
              2,
              false,
              { bytes: 2 << 20, rows: 3, holdFlush: false, store: "sim" },
              false,
              NOTHING_BEFORE,
            ],
            // A keyed delete's FTS mutation records, uncovered beside the turn.
            [
              [{ rows: 40, indexed: true, drop: false }],
              1 << 16,
              false,
              { bytes: 0, rows: 0, holdFlush: false },
              true,
              NOTHING_BEFORE,
            ],
            // An earlier write in the statement's own transaction: its rollback pin stays.
            [
              [{ rows: 1, indexed: true, drop: false }],
              1 << 16,
              false,
              { bytes: 0, rows: 0, holdFlush: false },
              false,
              { live: false, earlier: true, integrity: false },
            ],
            // `checkIntegrity` first: the startup budget's idle credit returns when asked.
            [
              [{ rows: 40, indexed: true, drop: false }],
              16,
              false,
              { bytes: 1 << 20, rows: 1, holdFlush: false },
              false,
              { live: false, earlier: false, integrity: true },
            ],
            // An open live query: its listener counted once, its records an outside holder.
            [
              [{ rows: 1, indexed: true, drop: false }],
              1 << 16,
              false,
              { bytes: 2 << 20, rows: 2, holdFlush: false },
              false,
              { live: true, earlier: false, integrity: false },
            ],
          ],
        },
      );
    } finally {
      Governor.stallAfterMs = previousStall;
    }
    reach.assertReached();
  }, 600_000);
