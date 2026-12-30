/**
 * What a long read keeps in memory while writes go on.
 *
 * Law (write/state.ts): "A snapshot captures one `WriteState` reference", and a view never
 * changes. So a snapshot reads the rows it opened with, whatever is written, flushed, merged or
 * truncated after it; and it can never read a memtable made after it opened. Hence, once no work
 * runs:
 * - **Kept.** A published memtable that an open snapshot holds keeps its key deltas.
 * - **Freed.** One that no open snapshot holds has given them back, however old the open ones are.
 *
 * Without the second rule, a long `checkIntegrity()` or an open cursor kept the key deltas of
 * every later memtable, about 400 bytes for each insert, until a commit waited for the reader.
 *
 * Generated: inserts, updates, deletes, rollbacks, TRUNCATE, flushes and index merges over
 * memtables of eight rows, with snapshots opened and closed in any order among them. Each is
 * compared with a copy of the rows made when it opened, by a scan and by the secondary index. Half
 * the histories crash too, some just after a commit of many memtables, and read what the log's
 * replay made before anything is flushed.
 *
 * Limits: one table; what a snapshot keeps beside memtables (its root, merged runs' readers, marks
 * of deleted rows) is held-release-ledger.test.ts' subject, not this one's.
 */
import { afterAll, expect, it } from "vitest";
import { createReach, OLDER_READER_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { Memtable } from "../write/memtable.js";
import { ReaderRegistry } from "../write/state.js";
import { batch, ints, rules } from "../write/test-support.js";
import type { PreparedPlan } from "../exec/executor.js";
import type { SnapshotImpl } from "../write/view.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const reach = createReach("next-older-reader-memory", OLDER_READER_REACH);

interface Reader {
  readonly snapshot: SnapshotImpl;
  /** The rows when it opened: id → v. */
  readonly rows: ReadonlyMap<number, number>;
  /** The memtables its state holds. */
  readonly memtables: ReadonlySet<Memtable>;
  readonly queries: readonly PreparedPlan[];
  truncated?: boolean;
  deleted?: boolean;
}

const VALUES = [0, 1, 2, 3, 4];

/** The memtables a state reads, with those a TRUNCATE replaced. */
function memtablesOf(snapshot: SnapshotImpl): Set<Memtable> {
  const out = new Set<Memtable>();
  for (const latest of snapshot.state.tables.values())
    for (let view: typeof latest | undefined = latest; view; view = view.replaced?.view)
      for (const memtable of view.memtables) out.add(memtable);
  return out;
}

const SEEDS = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
const histories = [
  ...seedsFor("next-older-reader-memory", SEEDS).map((seed) => ({ seed, crashes: false })),
  ...seedsFor("next-older-reader-memory-crash", SEEDS).map((seed) => ({ seed, crashes: true })),
];

for (const { seed, crashes } of histories)
  it(`seed ${String(seed)}${crashes ? ", with crashes" : ""}`, async () => {
    reach.beginHistory();
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    const core = await new StorageCore(8, { merges: { mode: "manual", fanIn: 2 } }).open();
    let path = core.harness.path;
    const readers: Reader[] = [];
    try {
      await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v INT)");
      await core.execute("CREATE INDEX t_v ON t(v)");
      const table = path.catalog.tableByName("t")?.id ?? 0;
      const rows = new Map<number, number>();
      /** Every memtable the table has had. */
      const seen = new Set<Memtable>();
      /** Those that the replay of the log made. */
      const replayed = new Set<Memtable>();
      let next = 1;
      const note = () => {
        const now = path.pin();
        for (const memtable of memtablesOf(now)) seen.add(memtable);
        now.release();
      };
      /** A scan, and an index probe for each value: planned with the catalog a reader opens at. */
      const plans = () => [
        core.prepare("SELECT id, v FROM t ORDER BY id"),
        ...VALUES.map((v) =>
          core.prepare(`SELECT id, v FROM t WHERE v = ${String(v)} ORDER BY id`),
        ),
      ];
      const verify = async ({ rows: of, queries, snapshot }: Omit<Reader, "memtables">) => {
        const expected = [...of].sort(([a], [b]) => a - b);
        for (const [at, prepared] of queries.entries()) {
          const result = await core.read(prepared, [], undefined, undefined, snapshot);
          expect(oracleRows(result).map((row) => [Number(row.id), Number(row.v)])).toEqual(
            at === 0 ? expected : expected.filter(([, v]) => v === at - 1),
          );
        }
      };
      const memory = () => {
        for (const memtable of seen) {
          if (memtable.state !== "published") continue;
          const holders = readers.filter((reader) => reader.memtables.has(memtable));
          expect(memtable.deltasDropped, "freed exactly when no open snapshot holds it").toBe(
            holders.length === 0,
          );
          if (holders.length > 0 && replayed.has(memtable))
            reach.reach("a reader of a replayed memtable that was flushed");
          if (holders.length > 0) reach.reach("a reader of a memtable that was flushed");
          else if (readers.length > 0)
            reach.reach("a reader older than a memtable that was flushed");
        }
      };
      const pin = () => {
        const snapshot = path.pin();
        const memtables = memtablesOf(snapshot);
        readers.push({ snapshot, rows: new Map(rows), memtables, queries: plans() });
        return memtables;
      };
      const crash = async () => {
        for (const reader of readers.splice(0)) reader.snapshot.release();
        if (int(3) > 0) {
          const from = next;
          next += 40 + int(400);
          await core.execute(
            `INSERT INTO t SELECT n, n % 5 FROM generate_series(${String(from)}, ${String(next - 1)}) x(n)`,
          );
          for (let id = from; id < next; id++) rows.set(id, id % 5);
          reach.reach("a crash after a large commit");
        }
        seen.clear();
        path = await core.harness.crash();
        for (let count = 1 + int(3); count > 0; count--) {
          for (const memtable of pin()) replayed.add(memtable);
          if (int(2) === 0) continue;
          await core.execute(`INSERT INTO t VALUES (${String(next)}, 3)`);
          rows.set(next++, 3);
        }
      };
      for (let step = 0; step < 70; step++) {
        if (crashes && int(12) === 0) await crash();
        const kind = int(20);
        if (kind < 7) {
          const values = Array.from({ length: 1 + int(6) }, () => [next++, int(5)] as const);
          await core.execute(
            `INSERT INTO t VALUES ${values.map(([id, v]) => `(${String(id)}, ${String(v)})`).join(", ")}`,
          );
          for (const [id, v] of values) rows.set(id, v);
        } else if (kind < 9) {
          const from = int(5),
            to = int(5);
          await core.execute(`UPDATE t SET v = ${String(to)} WHERE v = ${String(from)}`);
          for (const [id, v] of rows) if (v === from) rows.set(id, to);
        } else if (kind < 11) {
          const part = int(4);
          await core.execute(`DELETE FROM t WHERE id % 4 = ${String(part)}`);
          for (const id of [...rows.keys()])
            if (id % 4 === part) {
              rows.delete(id);
              for (const reader of readers) if (reader.rows.has(id)) reader.deleted = true;
            }
        } else if (kind === 11) {
          const tx = await path.begin();
          const statement = tx.statement({ rules });
          const keys = Array.from({ length: 12 }, (_, i) => 100_000 + step * 100 + i);
          await statement.table(table).insert(batch(ints(keys), ints(keys)), null);
          await statement.end();
          tx.rollback();
          if (readers.length > 0) reach.reach("a rolled back write behind a reader");
        } else if (kind === 12) {
          if (int(3) > 0) continue;
          await core.execute("TRUNCATE t");
          rows.clear();
          for (const reader of readers) reader.truncated = true;
        } else if (kind === 13) {
          const before = path.maintenance.merges;
          await path.runMaintenance();
          if (path.maintenance.merges > before && readers.length > 0)
            reach.reach("indexes merged behind a reader");
        } else if (kind < 16) await path.recycleLog();
        else if (kind < 18) {
          if (readers.length >= 4) continue;
          pin();
          if (readers.length > 1) reach.reach("two readers of different ages");
        } else if (readers.length > 0) {
          // In the order they opened.
          const at = int(readers.length);
          if (at > 0) reach.reach("a newer reader closed first");
          for (const closed of readers.splice(at, 1)) closed.snapshot.release();
        }
        note();
        await path.quiesce();
        memory();
        const reader = readers[int(readers.length)];
        if (reader !== undefined) {
          await verify(reader);
          if ([...reader.memtables].some((memtable) => memtable.state === "published"))
            reach.reach("read by the index after the flush");
          if (reader.deleted === true) reach.reach("rows deleted after the reader opened");
          if (reader.truncated === true) reach.reach("TRUNCATE behind a reader");
        }
      }
      for (const reader of readers) await verify(reader);
      const now = path.pin();
      await verify({ snapshot: now, rows, queries: plans() });
      now.release();
      for (const reader of readers.splice(0)) reader.snapshot.release();
      memory();
      await expect(path.checkIntegrity()).resolves.toMatchObject({ ok: true });
    } finally {
      for (const reader of readers) reader.snapshot.release();
      await core.close();
    }
    // A crashed engine keeps what it held.
    if (!crashes) expect(core.harness.governor.usedBytes).toBe(0);
  });

it.each(seedsFor("next-reader-registry", [1, 2, 3, 4, 5, 6, 7, 8]))(
  "the registry runs a release once no reader it waits for is open, in the order they came: seed %i",
  (seed) => {
    const random = mulberry32(seed),
      int = (n: number) => Math.floor(random() * n);
    const registry = new ReaderRegistry();
    /** The open readers and the releases that wait: each for the readers open when it came, from
     * the first that could hold what it releases. */
    const open: number[] = [];
    const waiting: Array<{ readonly by: ReadonlySet<number>; readonly bytes: number }> = [];
    const ran = new Set<object>();
    const due = (hold: { readonly by: ReadonlySet<number> }) => !open.some((id) => hold.by.has(id));
    const closeOne = () => {
      for (const id of open.splice(int(open.length + 1), 1)) registry.close(id);
    };
    /** Where a thing was made: the reader to open next then. */
    const made = [0];
    for (let step = 0; step < 400; step++) {
      const kind = int(4);
      if (kind === 0) {
        const next = registry.next;
        expect(registry.open()).toBe(next);
        open.push(next);
      } else if (kind === 1) closeOne();
      else if (kind === 2) made.push(registry.next);
      else {
        const since = made[int(made.length)] ?? 0;
        const hold = { by: new Set(open.filter((id) => id >= since)), bytes: 1 + int(1_000) };
        waiting.push(hold);
        const closes = int(8) === 0;
        registry.holdUntilOlderClose(
          () => {
            ran.add(hold);
            const earlier = waiting.slice(0, waiting.indexOf(hold));
            expect(earlier.filter((other) => due(other) && !ran.has(other))).toEqual([]);
            // What it lets go of may end another read.
            if (closes) closeOne();
          },
          () => hold.bytes,
          random() < 0.5 ? "resident" : "live",
          since,
        );
      }
      for (const hold of waiting) expect(ran.has(hold)).toBe(due(hold));
      expect(registry.heldPins).toBe(waiting.length - ran.size);
      const some = open.filter(() => random() < 0.5);
      for (const ids of [some, open, [...some, ...some], [registry.next]])
        expect(registry.blockedBytes(ids)).toBe(
          waiting
            .filter((hold) => ids.some((id) => hold.by.has(id)))
            .reduce((sum, { bytes }) => sum + bytes, 0),
        );
    }
  },
);

afterAll(() => reach.assertReached());
