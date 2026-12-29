/**
 * Statements under memory pressure while the storage under a flush is slow.
 *
 * Law (memory/README.md, "The backstop"; the memory guide): a wait is refused only when nothing
 * that runs could end it. A flush that waits for its storage runs, however long one operation
 * takes: once it has published its root, its memtable's memory comes back and the statement goes
 * on. So each statement below finishes, with the rows a table without any pressure would give.
 * Refused with 53200 after 0.3 s while a flush published its root over 0.6 s.
 */
// eslint-disable-next-line no-restricted-imports -- how busy the test's own thread is.
import { performance as nodePerformance } from "node:perf_hooks";
import { afterAll, expect, it, vi } from "vitest";
import { createReach, SLOW_STORAGE_REACH } from "../../testing/reach.js";
import { MinnowDatabaseClient as DatabaseClient } from "../owner/database-client.js";
import { QUIET_TICK_MS, QUIET_TICKS } from "../memory/governor.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { Harness } from "../write/test-support.js";
import { gatedBackend } from "./gated-storage.fixture.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

vi.setConfig({ testTimeout: 120_000 });

const reach = createReach("slow storage pressure", SLOW_STORAGE_REACH);
const MIB = 1024 * 1024;
const eventLoopUtilization = nodePerformance.eventLoopUtilization.bind(nodePerformance);
/** One slow operation: longer than the watch takes to refuse a wait nothing can end. */
const SLOW_MS = 2 * (QUIET_TICKS + 1) * QUIET_TICK_MS;
/** It goes on while the statement computes, so that on a slow machine it is still there when the
 * statement needs memory; but no longer than this. */
const SLOWEST_MS = 12 * SLOW_MS;
const STEP = 4_000;
const ROWS = 4 * STEP;

type Operation = "publish" | "writeData";
/** How many of each kind of operation are slow: a flush publishes one root, and writes many
 * extents. */
const SLOW_OPERATIONS: Readonly<Record<Operation, number>> = {
  publish: Infinity,
  writeData: 4,
};

/** Different for each row, and in no order of `id`: 16,001 is prime. */
const PAD_SQL = "lpad(((i * 7919) % 16001)::text, 32, '0') || repeat('x', 400)";
const pad = (id: number) => String((id * 7_919) % 16_001).padStart(32, "0") + "x".repeat(400);
const TABLE = Array.from({ length: ROWS }, (_, k) => ({ id: k + 1, v: k + 1, pad: pad(k + 1) }));
const BY_PAD = [...TABLE].sort((a, b) => (a.pad < b.pad ? -1 : 1));
const NUMBERED = (() => {
  const seen = new Map<number, number>();
  return BY_PAD.map(({ id, v }) => {
    const n = (seen.get(v % 7) ?? 0) + 1;
    seen.set(v % 7, n);
    return { id, n };
  }).sort((a, b) => a.id - b.id);
})();
const sums = (rows: ReadonlyArray<{ id: number; v: number }>) => ({
  n: rows.length,
  ids: rows.reduce((sum, row) => sum + row.id, 0),
  vs: rows.reduce((sum, row) => sum + row.v, 0),
});

type Rows = ReadonlyArray<Record<string, unknown>>;
/** Statements, the rows each returns, and the rows the table holds after it. */
const STATEMENTS: ReadonlyArray<{
  readonly name:
    "a sort" | "a grouping" | "a join" | "a window" | "an update" | "an insert" | "a delete";
  readonly sql: string;
  readonly rows?: Rows;
  readonly after?: ReadonlyArray<{ id: number; v: number }>;
}> = [
  {
    name: "a sort",
    sql: "SELECT id FROM t ORDER BY pad, id",
    rows: BY_PAD.map(({ id }) => ({ id })),
  },
  {
    name: "a grouping",
    sql: "SELECT pad, count(*)::int AS c FROM t GROUP BY pad ORDER BY c, pad LIMIT 3",
    rows: BY_PAD.slice(0, 3).map((row) => ({ pad: row.pad, c: 1 })),
  },
  {
    name: "a join",
    sql: "SELECT count(*)::int AS n FROM t a JOIN t b ON a.pad = b.pad",
    rows: [{ n: ROWS }],
  },
  {
    name: "a window",
    sql:
      "SELECT id, row_number() OVER (PARTITION BY v % 7 ORDER BY pad)::int AS n FROM t " +
      "ORDER BY id",
    rows: NUMBERED,
  },
  {
    name: "an update",
    sql: "UPDATE t SET v = v + 1",
    after: TABLE.map(({ id, v }) => ({ id, v: v + 1 })),
  },
  {
    name: "an insert",
    sql: "INSERT INTO t SELECT id + 1000000, v, pad FROM t",
    after: [...TABLE, ...TABLE.map(({ id, v }) => ({ id: id + 1_000_000, v }))],
  },
  {
    name: "a delete",
    sql: "DELETE FROM t WHERE id % 3 = 0",
    after: TABLE.filter(({ id }) => id % 3 !== 0),
  },
];

const CASES: ReadonlyArray<{
  readonly store: "memory" | "IndexedDB";
  readonly operation: Operation;
  readonly cap: number;
}> = [
  { store: "memory", operation: "publish", cap: 24 },
  { store: "memory", operation: "publish", cap: 32 },
  { store: "IndexedDB", operation: "publish", cap: 24 },
  { store: "IndexedDB", operation: "publish", cap: 32 },
  { store: "memory", operation: "writeData", cap: 32 },
  { store: "IndexedDB", operation: "writeData", cap: 32 },
];
it.each(CASES)(
  "answers every statement on $store at $cap MB while $operation is slow",
  async ({ store, operation, cap }) => {
    reach.beginHistory();
    for (const { name, sql, rows, after } of STATEMENTS) {
      const slow = { left: 0, running: 0 };
      // Ticks in a row a request waited in, while the slow operation ran and no memory moved.
      let still = 0,
        stamp = -1;
      const waiting = () =>
        Object.values(harness.governor.queueLengths).some((length) => length > 0);
      const harness = new Harness("strict", "memory", 4_096);
      Object.defineProperty(harness, "backend", {
        value: gatedBackend(
          store === "memory"
            ? harness.backend
            : createIndexedDbBackend({
                database: () => simIndexedDb(new SimDisk()),
                name: "slow storage",
                locks: new SimLocks(),
              }),
          operation,
          async () => {
            if (slow.left <= 0) return;
            slow.left--;
            slow.running++;
            const from = performance.now();
            for (;;) {
              const before = eventLoopUtilization();
              await new Promise((resolve) => setTimeout(resolve, QUIET_TICK_MS));
              const computes =
                eventLoopUtilization(eventLoopUtilization(), before).utilization > 0.5;
              const waits = waiting() && still < QUIET_TICKS;
              const lasted = performance.now() - from;
              if (lasted >= (computes || waits ? SLOWEST_MS : SLOW_MS)) break;
            }
            slow.running--;
          },
        ),
      });
      const owner = await publicOwner({
        capBytes: cap * MIB,
        core: new StorageCore(undefined, undefined, harness),
      });
      const { governor } = owner.core.harness;
      const watch = setInterval(() => {
        still = waiting() && slow.running > 0 && stamp === governor.progressStamp ? still + 1 : 0;
        stamp = governor.progressStamp;
        if (still >= QUIET_TICKS) reach.reach(`waited out a slow ${operation}`);
      }, QUIET_TICK_MS);
      try {
        const db = new DatabaseClient(owner.client, { ready: Promise.resolve() });
        await db.execute("CREATE TABLE t (id INT PRIMARY KEY, v INT, pad TEXT)");
        slow.left = SLOW_OPERATIONS[operation];
        for (let k = 0; k < ROWS; k += STEP)
          await db.execute(
            `INSERT INTO t SELECT i, i, ${PAD_SQL} ` +
              `FROM generate_series(${String(k + 1)}, ${String(k + STEP)}) s(i)`,
          );
        const result = await db.execute(sql);
        slow.left = 0;
        if (rows !== undefined) expect(result.rows(), name).toEqual(rows);
        const held = await db.query(
          "SELECT count(*)::int AS n, sum(id)::float8 AS ids, sum(v)::float8 AS vs FROM t",
        );
        expect(held.rows(), name).toEqual([sums(after ?? TABLE)]);
        expect(owner.core.harness.path.failure, name).toBeNull();
        reach.reach(`${name} finished`);
      } finally {
        clearInterval(watch);
        slow.left = 0;
        await owner.close();
      }
    }
  },
);

afterAll(() => {
  reach.assertReached();
});
