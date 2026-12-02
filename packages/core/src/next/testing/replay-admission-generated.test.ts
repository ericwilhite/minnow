/**
 * Replay of a crash tail through the native open (owner/native-boot.ts `openNativeOwner`), over
 * generated tails, memory caps, competing memory and outcomes.
 *
 * Law: the governor contract (memory/governor.ts rules 2/4/5/7, PROPOSAL "One memory governor")
 * and docs/engine/memory.mdx "Opening after a crash": below the cap an open completes, waits for
 * a temporary holder (cancellable through the open's signal), or is refused with a typed 53200
 * (`ReplayMemoryError`) whose requirement N exceeds the capacity M it was measured against and is
 * a lower bound of what the open needs; never an untyped failure or a livelock. A refused,
 * cancelled or crashed open leaves the log as it was: every committed row opens at a larger cap.
 *
 * Reopens when it fits (review of #70): N is what the open needs, not a multiple of it. An
 * unpressured open at 256 MiB measures the exact peak: N's own sum (`WriteCredits.growTo`) with
 * what replay actually allocates in place of each step's charge. Every refusal's N is at most that
 * peak plus the stated slack (`slackBound`: one step's key batch and leaves) and one prepaid state
 * pin, and an open at the smallest cap whose ordinary capacity holds that much is never a replay
 * refusal (it opens, or the owner's fixed minimum is refused), unpressured or beside competition. Two tails aim at a charge past what replay allocates: one value of 12 to 15 MiB (one
 * resize of a fresh arena), and a small row after a memtable filled by rows or bytes (the full
 * memtable's arena is never grown).
 *
 * Tails are written through a `Harness` whose flushes never publish (`beforeFlushPublish`), so the
 * rows stay in the log, then abandoned as a crashed process abandons them. The native open runs on
 * its own governor; the test reaches that governor only to add a competing holder or a queued
 * admission once the write owner's minimum is granted, and to watch the replay's growth wait.
 */
import { orderedSlabBytes } from "../write/ordered-entries.js";
import fc from "fast-check";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { createReach, REPLAY_ADMISSION_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { StorageCore } from "./storage-core.js";
import {
  replaySites,
  watchReplayAllocations,
  type AllocationWatch,
  type ReplayStep,
  type Unadmitted,
} from "./replay-allocations.js";
import { simDiskBytes } from "./replay-heap.js";
import { RECOVERY_SCAN_BYTES } from "../format/log-frame.js";
import { Governor, type Grant } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { openNativeOwner, type NativeOwner } from "../owner/native-boot.js";
import { pinBytes } from "../storage/root-pins.js";
import type { SimBackend } from "../storage/sim-disk.js";
import type { PhysicalType } from "../types.js";
import { yieldTask } from "../task.js";
import { need } from "../write/bytes.js";
import { WriteCredits } from "../write/credits.js";
import { REPLAY_ACTIVITY, ReplayMemoryError } from "../write/engine.js";
import { ReplayReadBudget, type ReplayRetry } from "../write/replay-read-budget.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  tableInput,
  TEXT,
  texts,
  onGroupWait,
  rules,
} from "../write/test-support.js";

const MiB = 1 << 20;
const BIGINT: PhysicalType = { kind: "int64" };
/** The replay's row growth (write/credits.ts `growTo` on the write path's row account). */
const GROWTH = "complete grow write path";

const SHAPES = [
  "rows",
  "wide",
  "commit",
  "deletes",
  "index",
  "indexRows",
  "indexWide",
  "staged",
  "keys",
  "gap",
  "huge",
  "afterFull",
  "alter",
  "sharedDeletes",
  "groups",
  "padIndex",
  "kitchen",
  "projection",
  "deleteIndexes",
  "memtableDeletes",
  "markGroups",
  "nullText",
] as const;
type Shape = (typeof SHAPES)[number];
/** none; a temporary holder that leaves at the replay's first row-growth wait; a queued
 * admission; or (round 8) a temporary holder that leaves on a timer, whatever the open waits for
 * then (a metadata wait, a flush after the open). */
type Pressure = "none" | "holder" | "queued" | "timed";
type Outcome = "complete" | "cancel" | "crash";

interface Case {
  readonly shape: Shape;
  /** Tail size class: about 2 MiB, or about 12 MiB (beyond the owner's idle forecasts). */
  readonly large: boolean;
  readonly capMiB: number;
  readonly pressure: Pressure;
  readonly outcome: Outcome;
  /** The "huge" tail's one value (MiB); 14 when absent. */
  readonly valueMiB?: number;
  /** The index tails' values (#70 round 5): one per row, few, or one for every row. */
  readonly values?: "distinct" | "duplicate" | "identical";
  /** The "keys" tail's index (#70 round 5): its column count and type, and NULL keys. "nul" is
   * distinct text keys led by eight 0x00 bytes, which the key encoding escapes to two bytes each
   * (round 9: a step's upper bound must cover them). */
  readonly keyColumns?: number;
  readonly keyType?: "int" | "bigint" | "text" | "nul";
  readonly nullKeys?: boolean;
  /** The "timed" pressure's holder: it leaves after this many ms (round 8). */
  readonly holderMs?: number;
  /** The "groups" tail's stored groups (#70 round 7): rows per group, and each row's KiB. */
  readonly groupRows?: 1 | 8;
  readonly rowKiB?: 16 | 32;
  /** The "projection" tail (#70 round 9 review): a table of `width` columns still in memory,
   * and an index over `projected` of them. */
  readonly width?: 4 | 16 | 32;
  readonly projected?: number;
  /** The "memtableDeletes" and "markGroups" tails (#70 round 12 review, P1): the fraction of each
   * memtable's or durable group's rows deleted, plus one (just past a growth point). */
  readonly deleteFraction?: 0.25 | 0.5 | 0.75 | 1;
  /** The "nullText" tail (#70 round 12 review, P1): one text value of `textBytes` and NULLs in
   * one nullable step, the NULLs first or after it. */
  readonly textBytes?: number;
  readonly nullFirst?: boolean;
}

type Reach = ReturnType<typeof createReach<(typeof REPLAY_ADMISSION_REACH)[number]>>;

/** Table id → row id → text value: what every open must find. */
type Model = Map<number, Map<number, string | null>>;

const value = (id: number, bytes: number) => String(id).padEnd(bytes, "x");

/**
 * Writes a tail of `shape` and abandons the path (a crashed process). Rows written before the
 * tail are flushed; the tail's are only in the log.
 */
async function writeTail(c: Case, reach: Reach) {
  let holding = false;
  // Small memtables where the shape needs freezes before its tail (row limits; bytes stay below).
  const memtableRows =
    c.shape === "kitchen"
      ? 64
      : c.shape === "groups"
        ? (c.groupRows ?? 8)
        : c.shape === "gap" || c.shape === "staged"
          ? 8
          : c.shape === "deletes"
            ? 64
            : c.shape === "markGroups"
              ? 65_536
              : c.shape === "afterFull" && !c.large
                ? 4
                : undefined;
  const h = new Harness("strict", "sim", memtableRows, undefined, {
    beforeFlushPublish: () => (holding ? new Promise<never>(() => undefined) : Promise.resolve()),
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  const path = await h.open();
  const model: Model = new Map();
  let written = 0;
  const create = async (name: string, wideKey = false) => {
    let id = 0;
    await autocommit(path, async (s) => {
      id =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput(
              name,
              [column("id", INT, false), column("v", TEXT, false)],
              wideKey ? { primaryKey: [1] } : {},
            ),
          })
        ).id ?? 0;
    });
    model.set(id, new Map());
    return id;
  };
  // The index tails' values: distinct, seven of them, or one (#70 round 5).
  const values = c.shape === "index" || c.shape === "indexRows" ? c.values : "distinct";
  const valueOf = (id: number, bytes: number) =>
    value(values === "identical" ? 0 : values === "duplicate" ? id % 7 : id, bytes);
  const insert = async (t: number, ids: number[], bytes: number) => {
    written += ids.length;
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(ids.map((id) => valueOf(id, bytes)))), null),
    );
    for (const id of ids) need(model.get(t)).set(id, valueOf(id, bytes));
  };
  /** A table of (id, v) and `extra` columns, with an index over each of `indexed` (or one over
   * all of them, `composite`). */
  const createWith = async (
    name: string,
    extra: Array<ReturnType<typeof column>>,
    indexed: number[][],
  ) => {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput(name, [column("id", INT, false), column("v", TEXT, false), ...extra]),
          })
        ).id ?? 0;
    });
    for (const [k, positions] of indexed.entries())
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: `${name}_${String(k)}`,
            tableId: t,
            columnIds: positions.map((at) => need(path.catalog.table(t)?.columns[at]).id),
            unique: false,
            role: "secondary",
          },
        });
      });
    model.set(t, new Map());
    return t;
  };
  const total = c.large ? 12 * MiB : 2 * MiB;
  const range = (from: number, count: number) => Array.from({ length: count }, (_, k) => from + k);
  switch (c.shape) {
    case "rows": {
      // Multi-row commits of mid-size values over four tables: each memtable stays below its
      // byte limit, so none freezes (a freeze would start a flush, which this tail holds).
      const tables = [await create("a"), await create("b"), await create("c"), await create("d")];
      holding = true;
      const bytes = 16 * 1024;
      for (let k = 0; k * 32 * bytes < total; k++)
        await insert(need(tables[k % tables.length]), range(k * 32, 32), bytes);
      reach.reach("multi-row tail");
      break;
    }
    case "wide": {
      // Large varlen values in one commit: `projected` rows (1 to 4), one large value alone, or
      // several just past a power of two in one multi-row step (#70 round 11 review, P1: two
      // 4 MiB + 8 B values were quoted an 8 MiB arena the dense append never makes).
      const t = await create("w");
      holding = true;
      const rows = c.projected ?? 1;
      const bytes = rows === 1 ? (c.large ? 9 * MiB : 2 * MiB) : (c.large ? 4 * MiB : MiB) + 8;
      await insert(t, range(1, rows), bytes);
      reach.reach(rows === 1 ? "large value tail" : "large values in one step tail");
      break;
    }
    case "commit": {
      // One commit past 2,048 rows: several replay steps for one logged insert (at most 6 MiB, so
      // its memtable does not freeze).
      const t = await create("c");
      holding = true;
      const count = 3000;
      await insert(t, range(1, count), c.large ? 2048 : 64);
      reach.reach("multi-step commit tail");
      break;
    }
    case "deletes": {
      // Wide-keyed rows flushed first, then a tail of deletes only (tombstones with their keys).
      const t = await create("d", true);
      // Large: twice the other tails, so the tombstones' keys outgrow the owner's idle credit.
      const bytes = 8 * 1024;
      const count = Math.floor((c.large ? 2 * total : total) / bytes);
      for (let from = 0; from < count; from += 64)
        await insert(t, range(from, Math.min(64, count - from)), bytes);
      // A row past them freezes the last full memtable: every row above is flushed, this one not.
      await insert(t, [-1], bytes);
      await path.quiesce();
      const view = path.pin();
      const located: number[] = [];
      try {
        const table = view.internalTable(t);
        for (const segment of table.segments)
          if (segment.kind !== "memory")
            for (let position = 0; position < segment.rowCount; position++)
              located.push(segment.index * 65_536 + position);
      } finally {
        view.release();
      }
      expect(located.length, "every row flushed before the deletes").toBe(count);
      holding = true;
      for (let from = 0; from < located.length; from += 128)
        await autocommit(path, (s) =>
          s.table(t).delete(batch(locators(located.slice(from, from + 128), t)), null),
        );
      for (let id = 0; id < count; id++) need(model.get(t)).delete(id);
      reach.reach("delete-only tail");
      break;
    }
    case "index":
    case "indexRows": {
      // Rows flushed, then CREATE INDEX in the tail: replay backfills it from the stored rows.
      // indexRows (#70 round 4): then rows in the same tail. The backfill fills a new, empty
      // memtable by its key deltas (past its byte limit when large: 13 MiB of keys), and the rows
      // land in that memtable. Its entry count is a power of two, so its key delta's arrays are
      // exactly full and double for the rows.
      const t = await create("i");
      const bytes = c.shape === "indexRows" ? 100 : 4 * 1024;
      const count =
        c.shape === "indexRows" ? (c.large ? 131_072 : 16_384) : Math.floor(total / bytes);
      const per = bytes < 1024 ? 2048 : 256;
      for (let from = 0; from < count; from += per)
        await insert(t, range(from, Math.min(per, count - from)), bytes);
      await path.quiesce();
      // The log holds the tail alone: the stored rows' commits are recycled.
      if (c.shape === "indexRows") await path.recycleLog();
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "i_v",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      if (values === "duplicate") reach.reach("duplicate index values");
      if (values === "identical") reach.reach("identical index values");
      if (c.shape === "indexRows") {
        // One commit: a second would find the backfilled memtable holding rows and full,
        // freeze it, and wait for a flush this tail holds.
        await insert(t, range(1_000_000, 2048), bytes);
        // Large: 13 MiB of 100-byte keys, past the memtable's 8 MiB.
        if (c.large) reach.reach("index build then rows tail");
      } else reach.reach("index backfill tail");
      break;
    }
    case "indexWide": {
      // #70 round 5's P1: w(id, n INT, v TEXT), 2,048 rows of one wide value, the same for every
      // row, flushed and recycled from the log; the tail is CREATE INDEX ON w(n). The backfill's
      // reads are refused by the chunk reader's directory charge (PageBudgetError), which replay
      // retries with its need admitted, as an extent read's refusal (at 64 and 96 MiB it escaped
      // untyped). The model compares n (the second column) for this table.
      const bytes = c.large ? 64 * 1024 : 8 * 1024;
      const wide = "w".repeat(bytes);
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [
                column("id", INT, false),
                column("n", INT, false),
                column("v", TEXT, false),
              ]),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      for (let from = 0; from < 2048; from += 32) {
        const ids = range(from, 32);
        written += ids.length;
        await autocommit(path, (s) =>
          s
            .table(t)
            .insert(
              batch(ints(ids), ints(ids.map((id) => id * 7)), texts(ids.map(() => wide))),
              null,
            ),
        );
        for (const id of ids) need(model.get(t)).set(id, (id * 7) as unknown as string);
      }
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "w_n",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach("wide rows index backfill");
      break;
    }
    case "staged": {
      // #70 round 5: a committed large transaction whose staged groups were never folded (its
      // flushes are held): replay makes a staged memtable per group, with a key delta per index.
      const indexes = c.large ? 12 : 4;
      const t = await createWith(
        "p",
        Array.from({ length: indexes }, (_, k) => column(`n${String(k)}`, INT, false)),
        Array.from({ length: indexes }, (_, k) => [2 + k]),
      );
      holding = true;
      const rows = c.large ? 8000 : 1000;
      const tx = await path.begin();
      for (let from = 0; from < rows; from += 500) {
        const s = tx.statement({ rules });
        const ids = range(from, Math.min(500, rows - from));
        await s
          .table(t)
          .insert(
            batch(
              ints(ids),
              texts(ids.map((id) => value(id, 200))),
              ...Array.from({ length: indexes }, (_, k) =>
                ints(ids.map((id) => (id * (k + 3)) % 9973)),
              ),
            ),
            null,
          );
        await s.end();
      }
      await (
        await tx.commit(null)
      ).durable;
      written += rows;
      for (const id of range(0, rows)) need(model.get(t)).set(id, value(id, 200));
      if ((path.state().root.tables.find((table) => table.tableId === t)?.staged.length ?? 0) > 0)
        reach.reach("staged commit tail");
      break;
    }
    case "keys": {
      // #70 round 5: a composite index of narrow keys, `keyColumns` columns of one type, each
      // value shared by eight rows, with NULL keys when asked.
      const n = c.keyColumns ?? 3;
      const type = c.keyType ?? "int";
      const physical = type === "int" ? INT : type === "bigint" ? BIGINT : TEXT;
      const text = (value: number | null) =>
        value === null
          ? null
          : type === "nul"
            ? `${"\0".repeat(8)}${String(value)}`
            : String(value);
      const nullable = c.nullKeys === true;
      const t = await createWith(
        "k",
        Array.from({ length: n }, (_, k) => column(`k${String(k)}`, physical, nullable)),
        [Array.from({ length: n }, (_, k) => 2 + k)],
      );
      holding = true;
      const rows = c.large ? 16_384 : 4096;
      // Keys with 0x00 bytes are distinct, so a step's bound has no shared keys to spare.
      const key = (id: number, k: number) =>
        nullable && (id + k) % 5 === 0 ? null : (type === "nul" ? id : id >> 3) * (k + 1);
      for (let from = 0; from < rows; from += 2048) {
        const ids = range(from, 2048);
        const keys = Array.from({ length: n }, (_, k) =>
          physical === TEXT
            ? texts(ids.map((id) => text(key(id, k))))
            : ints(
                ids.map((id) => key(id, k)),
                physical,
              ),
        );
        written += ids.length;
        await autocommit(path, (s) =>
          s.table(t).insert(batch(ints(ids), texts(ids.map((id) => value(id, 16))), ...keys), null),
        );
        for (const id of ids) need(model.get(t)).set(id, value(id, 16));
      }
      reach.reach("duplicate keys");
      if (n > 1) reach.reach("composite narrow keys");
      if (nullable) reach.reach("null keys");
      if (type === "nul") reach.reach("keys with 0x00 bytes");
      break;
    }
    case "gap": {
      // A transaction stages rows past the small memtable, then rolls back (its flushes publish);
      // the tail's rows then start past the ids it used (a forward gap in the log). Five rows stay
      // below the memtable's row and byte limits, so the held tail never freezes.
      const t = await create("g");
      const tx = await path.begin();
      for (let k = 0; k < 5; k++) {
        const s = tx.statement({ rules });
        const ids = range(1000 + k * 8, 8);
        await s.table(t).insert(batch(ints(ids), texts(ids.map((id) => value(id, 4096)))), null);
        await s.end();
      }
      tx.rollback();
      await path.quiesce();
      holding = true;
      for (let k = 0; k < 5; k++) await insert(t, [k], c.large ? 1536 * 1024 : 256 * 1024);
      if (path.maintenance.stagingRollbacks > 0) reach.reach("staged rollback gap tail");
      break;
    }
    case "huge": {
      // One value past the 8 MiB memtable bytes: its fresh arena resizes once, to 16 MiB.
      const t = await create("h");
      holding = true;
      await insert(t, [1], (c.valueMiB ?? 14) * MiB);
      reach.reach("huge value tail");
      break;
    }
    case "afterFull": {
      // A memtable full by bytes (one 8 MiB value) or by rows (four 1 MiB values, four rows per
      // memtable), its last arena exactly full; then a one-byte row, which opens a new memtable.
      const t = await create("f");
      holding = true;
      if (c.large) await insert(t, [1], 8 * MiB);
      else for (let id = 1; id <= 4; id++) await insert(t, [id], MiB);
      await insert(t, [100], 1);
      reach.reach("row after a full memtable");
      break;
    }
    case "alter":
    case "sharedDeletes": {
      // Round 6, as SQL over this harness: stored rows, flushed and recycled from the log, then
      // a tail. alter: ADD COLUMN with a default, rows, an index on the new column, another
      // column and a composite index over both (their backfills), and deletes. sharedDeletes:
      // rows whose indexed value is one of seven wide ones, then deletes of most of them (each
      // tombstone's key shared by many: charged once, as KeyDelta.add stores it).
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string, params: string[] = []) => core.execute(text, params);
      const alter = c.shape === "alter";
      const name = alter ? "a" : "e";
      const stored = alter ? (c.large ? 4000 : 1000) : c.large ? 3000 : 800;
      const width = alter ? 1000 : c.large ? 8000 : 2000;
      await sql(`CREATE TABLE ${name} (id INT PRIMARY KEY, v TEXT)`);
      if (!alter) await sql(`CREATE INDEX e_v ON e (v)`);
      const t = need(path.catalog.tableByName(name)).id;
      model.set(t, new Map());
      const valueAt = (id: number) =>
        alter ? String(id) + "v".repeat(width) : String(id % 7) + "e".repeat(width);
      for (let from = 1; from <= stored; from += 250) {
        const to = Math.min(stored, from + 249);
        written += to - from + 1;
        await sql(
          alter
            ? `INSERT INTO a SELECT g, g::text || $1 FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`
            : `INSERT INTO e SELECT g, (g % 7)::text || $1 FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
          [(alter ? "v" : "e").repeat(width)],
        );
        for (let id = from; id <= to; id++) need(model.get(t)).set(id, valueAt(id));
      }
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      if (alter) {
        const more = c.large ? 2000 : 500;
        await sql("ALTER TABLE a ADD COLUMN w TEXT DEFAULT 'dflt'");
        await sql(
          `INSERT INTO a SELECT g, g::text || $1, (g % 11)::text || $2 FROM generate_series(${String(stored + 1)}, ${String(stored + more)}) AS s(g)`,
          ["v".repeat(width), "w".repeat(300)],
        );
        written += more;
        for (let id = stored + 1; id <= stored + more; id++)
          need(model.get(t)).set(id, valueAt(id));
        await sql("CREATE INDEX a_w ON a (w)");
        await sql("ALTER TABLE a ADD COLUMN z INT");
        await sql("CREATE INDEX a_zw ON a (z, w)");
        await sql("DELETE FROM a WHERE id % 3 = 0");
        // A table the tail creates: replay creates it (its state published in a step).
        await sql("CREATE TABLE a2 (id INT PRIMARY KEY, v TEXT)");
        await sql("INSERT INTO a2 VALUES (1, 'one'), (2, 'two')");
        const t2 = need(path.catalog.tableByName("a2")).id;
        model.set(
          t2,
          new Map([
            [1, "one"],
            [2, "two"],
          ]),
        );
        written += 2;
        for (const id of [...need(model.get(t)).keys()])
          if (id % 3 === 0) need(model.get(t)).delete(id);
        reach.reach("alter tail");
      } else {
        const deleted = c.large ? 2048 : 512;
        await sql(`DELETE FROM e WHERE id <= ${String(deleted)}`);
        for (let id = 1; id <= deleted; id++) need(model.get(t)).delete(id);
        reach.reach("shared-key deletes tail");
      }
      break;
    }
    case "memtableDeletes":
    case "markGroups": {
      // #70 round 12 review (P1): deletion marks replayed in the tail. memtableDeletes: narrow
      // rows inserted in the tail too, so their marks go to replayed memtables (a `Map` no grant
      // saw). markGroups: rows stored in groups of 65,536 first, so their marks go to each
      // group's table, every group just past the same growth point (priced at 32 B a mark,
      // 25 MB more than paid for). The fraction of each memtable's or group's rows deleted.
      // No primary key: only the rows and their marks grow (the review's probes), and frozen
      // memtables that never publish hold no key deltas.
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("m", [column("id", INT, false), column("v", TEXT, false)], {
                primaryKey: null,
              }),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      const memory = c.shape === "memtableDeletes";
      const rows = memory ? (c.large ? 524_288 : 131_072) : c.large ? 2_097_152 : 262_144;
      const fraction = c.deleteFraction ?? 0.5;
      if (memory) holding = true;
      const chunk = 2048;
      for (let from = 0; from < rows; from += chunk) {
        const ids = range(from, chunk);
        written += chunk;
        await autocommit(path, (s) =>
          s.table(t).insert(batch(ints(ids), texts(ids.map(() => "v"))), null),
        );
        for (const id of ids) need(model.get(t)).set(id, "v");
      }
      if (!memory) {
        await path.quiesce();
        await path.recycleLog();
      }
      const view = path.pin();
      const located: number[] = [];
      const deleted: number[] = [];
      try {
        let first = 0;
        for (const segment of view.internalTable(t).segments) {
          if ((segment.kind === "memory") === memory) {
            const count = Math.min(segment.rowCount, Math.floor(segment.rowCount * fraction) + 1);
            for (let position = 0; position < count; position++) {
              located.push(segment.index * 65_536 + position);
              deleted.push(first + position);
            }
          }
          first += segment.rowCount;
        }
      } finally {
        view.release();
      }
      // Just past the fraction of each segment; all of them at a fraction of 1.
      expect(located.length, "rows to delete").toBeGreaterThan(Math.min(rows * fraction, rows - 1));
      holding = true;
      for (let from = 0; from < located.length; from += chunk)
        await autocommit(path, (s) =>
          s.table(t).delete(batch(locators(located.slice(from, from + chunk), t)), null),
        );
      for (const id of deleted) need(model.get(t)).delete(id);
      reach.reach(memory ? "memtable deletes tail" : "partly deleted durable groups tail");
      if (fraction === 0.5)
        reach.reach(memory ? "memtables deleted just past half" : "groups deleted just past half");
      break;
    }
    case "nullText": {
      // #70 round 12 review (P1): a nullable text step of one value at an arena growth point and
      // NULLs, in either order. With NULL first and 8 MiB + 16 B, the quote paid for an 8 MiB
      // arena more than the dense append makes (refused at 32-40 MiB, main opened at 38).
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("n", [column("id", INT, false), column("v", TEXT, true)]),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      holding = true;
      const wide = "w".repeat(c.textBytes ?? 8 * MiB + 16);
      const nulls = c.large ? 63 : 1;
      const vs: Array<string | null> = Array.from({ length: nulls }, () => null);
      if (c.nullFirst === false) vs.unshift(wide);
      else vs.push(wide);
      const ids = range(0, vs.length);
      written += ids.length;
      await autocommit(path, (s) => s.table(t).insert(batch(ints(ids), texts(vs)), null));
      ids.forEach((id, k) => need(model.get(t)).set(id, vs[k] ?? null));
      reach.reach("mixed-validity text tail");
      if (c.nullFirst !== false && c.textBytes === 8 * MiB + 16)
        reach.reach("NULL before a value past an arena growth point");
      break;
    }
    case "deleteIndexes": {
      // #70 round 10 review (P1): one DELETE commit of many rows with small keys over one to
      // eight indexes. Its decoder built an array for each key and a list for each row, 30.5 MB
      // beyond its charge at 16,384 rows and eight indexes; the heap is sampled as it returns.
      // Round 11 review (P1): with no index at all, the replay's deletion marks of durable rows
      // were all that grew, uncharged (29.6 MB for a million): that tail deletes enough durable
      // rows that uncharged marks would pass the heap allowance (`HEAP_ALLOWANCE`).
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string) => core.execute(text, []);
      const indexes = deleteSecondaries(c);
      const rows = indexes === 0 ? (c.large ? 524_288 : 393_216) : c.large ? 16_384 : 4096;
      const columns = Array.from(
        { length: Math.max(1, indexes) },
        (_, k) => `c${String(k)} int`,
      ).join(", ");
      await sql(`CREATE TABLE x (id int${indexes === 0 ? "" : " PRIMARY KEY"}, ${columns})`);
      for (let k = 0; k < indexes; k++)
        await sql(`CREATE INDEX x_${String(k)} ON x (c${String(k)})`);
      const t = need(path.catalog.tableByName("x")).id;
      model.set(t, new Map());
      const values = Array.from(
        { length: Math.max(1, indexes) },
        (_, k) => `g * ${String(k + 3)}`,
      ).join(", ");
      await sql(
        `INSERT INTO x SELECT g, ${values} FROM generate_series(1, ${String(rows)}) AS s(g)`,
      );
      written += rows;
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      await sql("DELETE FROM x");
      reach.reach("delete × index count tail");
      if (indexes === 0) reach.reach("delete with no index tail");
      break;
    }
    case "groups": {
      // #70 round 7 (the round-6 review's P1 and P2): incompressible wide rows stored in small
      // groups (one or eight rows each), flushed and recycled; the tail is CREATE INDEX. Each
      // backfill read is one group's pages: retried attempts converge, the refusal is a lower
      // bound (a read capped at its admission), and the read's need does not vary by attempt.
      const bytes = (c.rowKiB ?? 16) * 1024;
      const rows = c.large ? 2048 : 256;
      let t = 0;
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [
                column("id", INT, false),
                column("n", INT, false),
                column("v", TEXT, false),
              ]),
            })
          ).id ?? 0;
      });
      model.set(t, new Map());
      let state = 12345;
      const ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
      const random = (id: number) => {
        const chars: string[] = [String(id), ":"];
        for (let i = 0; i < bytes; i++) {
          state = (Math.imul(state, 1103515245) + 12345) >>> 0;
          chars.push(ALPHABET[state & 63] ?? "A");
        }
        return chars.join("");
      };
      for (let from = 0; from < rows; from += 32) {
        const ids = range(from, Math.min(32, rows - from));
        written += ids.length;
        await autocommit(path, (s) =>
          s
            .table(t)
            .insert(batch(ints(ids), ints(ids.map((id) => id * 7)), texts(ids.map(random))), null),
        );
        for (const id of ids) need(model.get(t)).set(id, (id * 7) as unknown as string);
        if ((from / 32) % 8 === 7) await path.quiesce();
      }
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "w_n",
            tableId: t,
            columnIds: [need(path.catalog.table(t)?.columns[1]).id],
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach(
        c.groupRows === 1 ? "one-row groups index backfill" : "small groups index backfill",
      );
      break;
    }
    case "projection": {
      // #70 round 9 review's P1: an index built over rows still in memory, of a table of
      // `width` columns, `projected` of them indexed. Its read made a placeholder for every
      // other column of every row (9.9 MB for 512 rows of 32 columns) before its first charge.
      const width = c.width ?? 32;
      const projected = Math.min(c.projected ?? 1, width - 2);
      const extra = Array.from({ length: width - 2 }, (_, k) =>
        column(`c${String(k)}`, INT, false),
      );
      const t = await createWith("x", extra, []);
      const rows = c.large ? 512 : 128;
      holding = true;
      const ids = range(0, rows);
      written += rows;
      await autocommit(path, (s) =>
        s
          .table(t)
          .insert(
            batch(
              ints(ids),
              texts(ids.map((id) => value(id, 16))),
              ...extra.map((_, k) => ints(ids.map((id) => id * (k + 1)))),
            ),
            null,
          ),
      );
      for (const id of ids) need(model.get(t)).set(id, value(id, 16));
      await autocommit(path, async (s) => {
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            name: "x_p",
            tableId: t,
            columnIds: Array.from(
              { length: projected },
              (_, k) => need(path.catalog.table(t)?.columns[2 + k]).id,
            ),
            unique: false,
            role: "secondary",
          },
        });
      });
      reach.reach("index over a wide memtable");
      if (width >= 32 && projected === 1) reach.reach("one of 32 columns indexed");
      break;
    }
    case "padIndex": {
      // #70 round 7 (the round-6 review's compose 10 and 11): stored rows in g (two indexes) and
      // q (one), a DELETE flushed into g's group bitmaps, recycled; then a tail past the
      // recovery row floor (wide rows in three other tables) before the backfills: CREATE INDEX
      // on g (its bitmaps read, a new memtable for its delta), rows in g, a second index on g
      // (a key delta in the live memtable), and an index on q.
      const core = new StorageCore(undefined, undefined, h);
      const sql = (text: string, params: string[] = []) => core.execute(text, params);
      const stored = c.large ? 20_000 : 5000;
      await sql("CREATE TABLE g (id INT PRIMARY KEY, v TEXT, w TEXT)");
      await sql("CREATE INDEX g_w ON g (w)");
      await sql("CREATE TABLE q (id INT PRIMARY KEY, v TEXT)");
      const g = need(path.catalog.tableByName("g")).id;
      const q = need(path.catalog.tableByName("q")).id;
      model.set(g, new Map());
      model.set(q, new Map());
      for (let from = 1; from <= stored; from += 2500) {
        const to = Math.min(stored, from + 2499);
        written += 2 * (to - from + 1);
        const span = `generate_series(${String(from)}, ${String(to)}) AS s(k)`;
        await sql(`INSERT INTO g SELECT k, 'g' || k::text, (k % 13)::text FROM ${span}`);
        await sql(`INSERT INTO q SELECT k, 'q' || k::text FROM ${span}`);
        for (let id = from; id <= to; id++) {
          need(model.get(g)).set(id, `g${String(id)}`);
          need(model.get(q)).set(id, `q${String(id)}`);
        }
      }
      await path.quiesce();
      await sql("DELETE FROM g WHERE id % 4 = 0");
      for (let id = 4; id <= stored; id += 4) need(model.get(g)).delete(id);
      await path.quiesce();
      await path.recycleLog();
      // The deletes are in stored groups' bitmaps (what the backfill reads), not in a memtable.
      const pinned = path.pin();
      let bitmaps = 0;
      try {
        for (const segment of pinned.internalTable(g).segments)
          if (segment.kind !== "memory" && (await segment.deletions()) !== null) bitmaps++;
      } finally {
        pinned.release();
      }
      expect(bitmaps, "the DELETE is stored in group bitmaps").toBeGreaterThan(0);
      holding = true;
      const pads = c.large ? 3 : 2;
      for (let k = 0; k < 3; k++) {
        await sql(`CREATE TABLE p${String(k)} (id INT PRIMARY KEY, v TEXT)`);
        const p = need(path.catalog.tableByName(`p${String(k)}`)).id;
        model.set(p, new Map());
        for (let id = 1; id <= pads; id++) {
          written++;
          const padded = String(id).padEnd(MiB, "p");
          await sql(`INSERT INTO p${String(k)} VALUES (${String(id)}, $1)`, [padded]);
          need(model.get(p)).set(id, padded);
        }
      }
      await sql("CREATE INDEX g_v ON g (v)");
      await sql(
        `INSERT INTO g SELECT k, 'g' || k::text, $1 FROM generate_series(${String(stored + 1)}, ${String(stored + 500)}) AS s(k)`,
        ["x".repeat(2000)],
      );
      written += 500;
      for (let id = stored + 1; id <= stored + 500; id++)
        need(model.get(g)).set(id, `g${String(id)}`);
      await sql("CREATE INDEX g_vw ON g (v, w)");
      await sql("CREATE INDEX q_v ON q (v)");
      reach.reach("index backfill past the row floor");
      reach.reach("stored deletions under a tail index");
      break;
    }
    case "kitchen": {
      // Round 8 (the round-7 review's compose 9): stored rows under four indexes in 64-row
      // memtables; a tail of wide pad rows past the log's recycle size, so the open recycles and
      // flushes at once, with index builds still pending; ALTER, more rows, index builds, updates
      // and deletes. Beside a holder that leaves on a timer, that first flush's freeze needed
      // metadata the holder had: the flush loop died, and close() threw untyped with 18 MB held.
      const core = new StorageCore(undefined, undefined, h);
      // `repeat('c', n)` as a bound parameter (the lowering has no repeat()).
      const sql = (text: string) => {
        const params: string[] = [];
        const q = text.replace(/repeat\('([^']*)', (\d+)\)/g, (_m, ch: string, n: string) => {
          params.push(ch.repeat(Number(n)));
          return "$" + String(params.length);
        });
        return core.execute(q, params);
      };
      const W = 600,
        N = 1000,
        pads = c.large ? 3 : 1;
      await sql("CREATE TABLE k(id INT PRIMARY KEY, t TEXT, u TEXT, n INT, m INT, body TEXT)");
      for (const index of ["k_t ON k(t)", "k_ut ON k(u, t)", "k_n ON k(n)", "k_nm ON k(n, m)"])
        await sql(`CREATE INDEX ${index}`);
      for (const pad of ["pad1", "pad2", "pad3"])
        await sql(`CREATE TABLE ${pad}(id INT PRIMARY KEY, v TEXT)`);
      const k = need(path.catalog.tableByName("k")).id;
      model.set(k, new Map());
      const ins = async (from: number, to: number) => {
        written += to - from + 1;
        await sql(
          `INSERT INTO k(id, t, u, n, m, body) SELECT g, (g % 13)::text || repeat('t', ${String(W)}), CASE WHEN g % 3 = 0 THEN NULL ELSE (g % 5)::text || repeat('u', ${String(W)}) END, CASE WHEN g % 4 = 0 THEN NULL ELSE g % 17 END, g, g::text || repeat(' alpha beta', 30) FROM generate_series(${String(from)}, ${String(to)}) AS s(g)`,
        );
        for (let id = from; id <= to; id++)
          need(model.get(k)).set(id, String(id % 13) + "t".repeat(W));
      };
      for (let from = 1; from <= N; from += 500) await ins(from, Math.min(N, from + 499));
      await path.quiesce();
      await path.recycleLog();
      holding = true;
      for (const pad of ["pad1", "pad2", "pad3"]) {
        const p = need(path.catalog.tableByName(pad)).id;
        model.set(p, new Map());
        for (let id = 0; id < pads; id++) {
          written++;
          await sql(`INSERT INTO ${pad} SELECT ${String(id)}, repeat('p', ${String(MiB)})`);
          need(model.get(p)).set(id, "p".repeat(MiB));
        }
      }
      await sql("ALTER TABLE k ADD COLUMN w TEXT DEFAULT 'dflt'");
      await ins(N + 1, N + 1500);
      await sql("CREATE INDEX k_w ON k(w)");
      await sql(`UPDATE k SET w = (id % 7)::text || repeat('w', ${String(W)}) WHERE id % 4 = 0`);
      await sql("DELETE FROM k WHERE id % 5 = 0");
      await sql("ALTER TABLE k ADD COLUMN z INT");
      await sql("CREATE INDEX k_zw ON k(z, w)");
      await sql("UPDATE k SET z = id % 9 WHERE id % 6 = 1");
      await sql("CREATE TABLE k2(id INT PRIMARY KEY, v TEXT)");
      await sql("CREATE INDEX k2_v ON k2(v)");
      await sql(
        `INSERT INTO k2 SELECT g, (g % 3)::text || repeat('v', ${String(W)}) FROM generate_series(1, 1000) AS s(g)`,
      );
      written += 1000;
      await sql("DELETE FROM k2 WHERE id <= 600");
      await sql("DELETE FROM k WHERE id <= 900 AND id % 5 <> 0");
      const k2 = need(path.catalog.tableByName("k2")).id;
      model.set(k2, new Map());
      for (let id = 601; id <= 1000; id++)
        need(model.get(k2)).set(id, String(id % 3) + "v".repeat(W));
      for (const id of [...need(model.get(k)).keys()])
        if (id % 5 === 0 || id <= 900) need(model.get(k)).delete(id);
      reach.reach("kitchen tail");
      break;
    }
  }
  await h.abandon();
  return { h, model, written };
}

/** Every row of `model`, exactly, in a harness opened at 256 MiB on a fresh governor. */
async function checkRows(h: Harness, model: Model): Promise<void> {
  Object.defineProperty(h, "governor", { value: new Governor(256 * MiB), configurable: true });
  const path = await h.open();
  try {
    const view = path.pin();
    try {
      for (const [t, rows] of model) {
        // id and v: an altered table's added columns are not in its stored rows' groups.
        const found = await rowsOf(view, t, 2);
        expect(new Map(found.map((row) => [Number(row[0]), row[1]])), `table ${String(t)}`).toEqual(
          rows,
        );
      }
    } finally {
      view.release();
    }
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes).toBe(0);
}

/**
 * Opens `backend` natively at `capMiB` with `pressure` added on the owner's governor once its
 * write owner minimum is granted. `onWait` runs when the replay's row growth waits.
 */
async function nativeOpen(
  h: Harness,
  capMiB: number,
  pressure: Pressure,
  onWait: (release: () => void) => void,
  signal?: AbortSignal,
  holderMs = 250,
) {
  let timer: ReturnType<typeof setTimeout> | null = null;
  // Whether the timed holder's timer fired while the open was still running.
  const timed = { fired: false, settled: false };
  const competing: {
    reader: Grant | null;
    queued: Promise<Grant> | null;
    governor: Governor | null;
  } = { reader: null, queued: null, governor: null };
  const queuedAbort = new AbortController();
  let waits: ReturnType<typeof onGroupWait> | null = null;
  const release = () => {
    competing.reader?.close();
    competing.reader = null;
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const admitGroup = Governor.prototype.admitGroup;
  const spy = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
    this: Governor,
    options,
  ) {
    if (competing.governor === null) {
      // The native owner's governor: its first group admission is the write owner minimum.
      const governor = (competing.governor = this);
      const stop = governor.observeGrants((event) => {
        if (event.label !== "write owner minimum") return;
        stop();
        queueMicrotask(() => {
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          if (pressure === "holder" || pressure === "timed")
            competing.reader = governor.tryAdmit({
              label: "temporary reader",
              minimumBytes: free,
              spillable: false,
            });
          // The timed holder leaves on its timer only (the case's onWait decides: release,
          // cancel or power loss), whatever the open waits for then.
          if (pressure === "timed")
            timer = setTimeout(() => {
              timer = null;
              // After the open settled the holder just leaves (no cancel or power loss then).
              if (timed.settled) {
                release();
                return;
              }
              timed.fired = true;
              onWait(release);
            }, holderMs);
          // Reader A leaves the replay room; query B queues for more than A leaves plus what the
          // owner's idle credit can return, so the replay grows while an admission is queued
          // (served as holder growth, ahead of B).
          if (pressure === "queued") {
            competing.reader = governor.tryAdmit({
              label: "reader A",
              minimumBytes: Math.floor(free * 0.45),
              spillable: false,
            });
            const queued = governor.admit({
              label: "queued query B",
              // More than the owner's idle credit could make room for: it stays queued.
              minimumBytes: Math.min(
                governor.capBytes - governor.reserveBytes,
                free - Math.floor(free * 0.45) + 32 * MiB,
              ),
              spillable: false,
              signal: queuedAbort.signal,
            });
            queued.catch(() => undefined);
            competing.queued = queued;
          }
        });
      });
      waits = onGroupWait(governor, GROWTH, () => {
        if (pressure !== "timed") onWait(release);
      });
    }
    return admitGroup.call(this, options);
  });
  let owner: NativeOwner | null = null;
  let error: unknown = null;
  try {
    owner = await openNativeOwner({
      backend: h.backend,
      memoryLimitBytes: capMiB * MiB,
      ...(signal === undefined ? {} : { signal }),
    });
  } catch (caught) {
    error = caught;
  } finally {
    timed.settled = true;
    spy.mockRestore();
  }
  const settle = async () => {
    if (timer !== null) clearTimeout(timer);
    timer = null;
    release();
    queuedAbort.abort();
    const queued = competing.queued;
    if (queued !== null)
      await queued.then(
        (grant) => grant.close(),
        () => undefined,
      );
  };
  return {
    owner,
    error,
    timedFired: timed.fired,
    waits: waits as ReturnType<typeof onGroupWait> | null,
    governor: competing.governor,
    settle,
  };
}

/**
 * A cancelled open rejects at once; a read it had in flight returns its buffers when that I/O
 * completes. Waits a bounded number of task turns for that.
 */
async function drained(governor: Governor): Promise<void> {
  for (let turn = 0; turn < 100 && governor.usedBytes > 0; turn++) await yieldTask();
}

/** The capacity `growTo` measures a refusal against: the cap less its reserve. */
const ordinary = (capBytes: number) => {
  const governor = new Governor(capBytes);
  return governor.capBytes - governor.reserveBytes;
};

/**
 * The exact peak of an unpressured open at 256 MiB, as N counts it but with what replay actually
 * allocates in place of each step's charge: the most the write owner's accounts allocate at once
 * (their `allocated` and loans, not the credit they hold), plus the owner's mandatory holdings
 * every growth counts (`WriteCredits.ownerHoldingsBytes`: the fixed cache floor and the space's
 * permanent bytes). With it, every replay step and every allocation nothing admitted
 * (testing/replay-allocations.ts).
 */
async function exactPeak(h: Harness): Promise<{
  peak: number;
  steps: ReplayStep[];
  unadmitted: Unadmitted[];
  heap: NonNullable<ReturnType<AllocationWatch["heap"]>>;
  readHeap: ReturnType<AllocationWatch["readHeap"]>;
}> {
  // With the heap side (round 8): live memory against all the governor holds, at sampled steps.
  const watch = watchReplayAllocations(RECOVERY_SCAN_BYTES, () => simDiskBytes(h.disk));
  try {
    const opened = await nativeOpen(h, 256, "none", (release) => {
      release();
    });
    watch.opened();
    await opened.settle();
    // The open's own error, if it failed (#70 round 8: reported as "a write-path invariant does
    // not hold" from need()).
    if (opened.error !== null)
      throw opened.error instanceof Error
        ? opened.error
        : new Error("The open failed", { cause: opened.error });
    await need(opened.owner).close();
    return {
      peak: watch.peak() + watch.owner(),
      steps: watch.steps,
      unadmitted: watch.unadmitted(),
      heap: need(watch.heap()),
      readHeap: watch.readHeap(),
    };
  } finally {
    watch.stop();
    const sites = replaySites();
    // MINNOW_REPLAY_SITES: every allocation's site so far, for the README's inventory.
    if (sites !== undefined)
      console.info(
        [...sites].map(([site, bytes]) => `replay site\t${String(bytes)}\t${site}`).join("\n"),
      );
  }
}

/** One replay step as `watchRefusals` saw it. */
interface WatchedStep {
  readonly charged: number;
  /** The first allocation the row account refused in a store step (0 if none). A read attempt's
   * failing request is its budget's `fatal`, set once `#replayRead` has caught it. */
  refused: number;
  /** Its own admission was refused (`growTo` or the prepaid pin): its work never ran. */
  admissionRefused: boolean;
  /** A read attempt's budget (null for a store). */
  readonly budget: ReplayReadBudget | null;
}

/**
 * Replay steps (`holdRowsWhileWaiting`), the first allocation refused in each, and whether the
 * step's own admission was refused, while an open runs.
 */
function watchRefusals() {
  const steps: WatchedStep[] = [];
  let current: WatchedStep | null = null;
  let read: ReplayReadBudget | null = null;
  const patched = new WeakSet();
  const observe = ReplayReadBudget.observe;
  const observing = (ReplayReadBudget.observe = (budget) => {
    observe?.(budget);
    read = budget;
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const hold = WriteCredits.prototype.holdRowsWhileWaiting;
  const spy = vi.spyOn(WriteCredits.prototype, "holdRowsWhileWaiting").mockImplementation(function (
    this: WriteCredits,
    bytes: number,
  ) {
    const rows = this.rows as unknown as { allocate: (bytes: number) => boolean };
    if (!patched.has(rows)) {
      patched.add(rows);
      const allocate = rows.allocate.bind(rows);
      rows.allocate = (wanted: number) => {
        const ok = allocate(wanted);
        if (!ok && current !== null && current.refused === 0) current.refused = wanted;
        return ok;
      };
    }
    const release = hold.call(this, bytes);
    const budget = read;
    read = null;
    const step: WatchedStep = { charged: bytes, refused: 0, admissionRefused: false, budget };
    current = step;
    steps.push(step);
    return () => {
      // A read's own budget refuses past its admission without asking the account.
      if (budget !== null && budget.fatal > 0) step.refused = budget.fatal;
      if (current === step) current = null;
      release();
    };
  });
  // A step's admission (write/engine.ts #replayStep): a refusal there ends the step unrun.
  const refusedAdmission = <T>(result: T): T => {
    const step = current;
    const mark = (error: unknown) => {
      if (error instanceof MemoryAdmissionError && step !== null) step.admissionRefused = true;
    };
    if (result instanceof Promise) result.catch(mark);
    return result;
  };
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const grow = WriteCredits.prototype.growTo;
  const growing = vi.spyOn(WriteCredits.prototype, "growTo").mockImplementation(function (
    this: WriteCredits,
    ...args: Parameters<WriteCredits["growTo"]>
  ) {
    return refusedAdmission(grow.apply(this, args));
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const prepare = WriteCredits.prototype.prepareMetadata;
  const preparing = vi
    .spyOn(WriteCredits.prototype, "prepareMetadata")
    .mockImplementation(function (this: WriteCredits, ...args) {
      try {
        return refusedAdmission(prepare.apply(this, args));
      } catch (error) {
        if (error instanceof MemoryAdmissionError && current !== null)
          current.admissionRefused = true;
        throw error;
      }
    });
  return {
    steps,
    stop: () => {
      spy.mockRestore();
      growing.mockRestore();
      preparing.mockRestore();
      if (ReplayReadBudget.observe === observing) ReplayReadBudget.observe = observe;
    },
  };
}

/**
 * The most a replay step's charge may exceed what it allocates (docs/engine/memory.mdx "Opening
 * after a crash"), for a tail that wrote `rows` rows: its key batch (1.5 MiB: the 1 MiB target and
 * the replaced half beside it), 64 KiB of rounding, and for each of a table's indexes (a primary
 * key, and the built index for the index tails) the leaves of a split of every leaf the step's
 * 2,048 entries may reach: 2,049 leaves in slabs of 16 (`orderedSlabBytes`), the leaf list's two
 * arrays' headers, and 16 bytes for each leaf before and after.
 */
/** The deleteIndexes tail's secondary indexes: `keyColumns - 1` (0 to 7; 8 in a pinned example). */
const deleteSecondaries = (c: Case): number => (c.keyColumns ?? 5) - 1;
/** Its indexes in all: none without a secondary (no primary key either), else those and the key. */
const deleteIndexTotal = (c: Case): number =>
  deleteSecondaries(c) === 0 ? 0 : deleteSecondaries(c) + 1;

/** How far a step's charge may exceed its use, as a factor, beyond the stated slack. */
const QUOTE_FACTOR = 1.25;

const slackBound = (rows: number, indexes: number) =>
  1.5 * MiB +
  64 * 1024 +
  indexes * (orderedSlabBytes(2049) + 512 + 16 * (2049 + Math.ceil(rows / 32)));

/** The state pin each replay step prepays as metadata before it runs (write/engine.ts
 * `#replayStep`), whether or not it publishes one: in N, never in what replay allocates. */
const REPLAY_PIN = pinBytes("current state");
/**
 * What replay may hold beyond the governor's holdings, live after a full collection: its JS
 * objects (states, catalogs, memtables' bookkeeping), which no account charges by design, plus
 * collector noise. Deletion marks of durable rows are charged (`GroupDeletes`; #70 round 11 review,
 * P1: a million of them were 29.6 MB here). Every buffer the size of the data is charged. Measured on the
 * committed seeds (testing/replay-heap.ts): at most 5.6 MB, an index build over 2,048 one-row
 * groups (its snapshot's segments and parsed group roots, about 2.8 KB a group), and 3.3 MB, an
 * index build over 15 MiB values. Before round 8 a 14 MiB value showed 14.5 MB here (its decoded
 * copies) and 1,000 staged groups with 13 key deltas each 38.7 MB (the deltas' array headers).
 */
const HEAP_ALLOWANCE = 8 * MiB;
/**
 * An index build over many small groups holds no per-group object past its group (#70 round 8
 * review: each visited group's root and entry stayed until the build's end, about 2.9 KB a group,
 * 12.6 MB at 4,096 groups; and the page cache charged 64 bytes an entry for about 500 live). The
 * groups tails walk up to 2,048 groups: about 0.5 MB measured, 3.6 MB with the roots kept.
 */
const GROUP_WALK_ALLOWANCE = MiB;
/** Inside a read attempt, against what it and the owner's accounts charged meanwhile: the
 * collector's noise (the review's 128 KiB). */
const READ_ALLOWANCE = 128 * 1024;

/** The smallest whole-MiB cap whose ordinary capacity holds `bytes`. */
const fitCap = (bytes: number) => {
  let capMiB = Math.max(1, Math.ceil(bytes / MiB));
  while (ordinary(capMiB * MiB) < bytes) capMiB++;
  return capMiB;
};

const EXAMPLES: Array<[Case]> = [
  // #70 round 12 review (P1): 524,288 deletes of rows still in replayed memtables, just past
  // half of each, and partial deletes of 32 durable groups of 65,536 rows, just past half of each.
  [
    {
      shape: "memtableDeletes",
      large: true,
      capMiB: 64,
      pressure: "none",
      outcome: "complete",
      deleteFraction: 0.5,
    },
  ],
  [
    {
      shape: "markGroups",
      large: true,
      capMiB: 128,
      pressure: "none",
      outcome: "complete",
      deleteFraction: 0.5,
    },
  ],
  // #70 round 12 review (P1): a NULL, then 8 MiB + 16 B of text, in one nullable step at 34 MiB
  // (refused up to 40 MiB, quoted an 8 MiB arena the dense append never makes).
  [
    {
      shape: "nullText",
      large: false,
      capMiB: 34,
      pressure: "none",
      outcome: "complete",
      textBytes: 8 * MiB + 16,
      nullFirst: true,
    },
  ],
  // #70 round 10 review (P1): one DELETE of 16,384 rows over eight indexes, sampled at decode,
  // beside a queued admission.
  [
    {
      shape: "deleteIndexes",
      large: true,
      capMiB: 256,
      pressure: "queued",
      outcome: "complete",
      keyColumns: 9,
    },
  ],
  // #70 round 11 review (P1): 524,288 durable rows deleted with no index at all.
  [
    {
      shape: "deleteIndexes",
      large: true,
      capMiB: 64,
      pressure: "none",
      outcome: "complete",
      keyColumns: 1,
    },
  ],
  // The review's P0: a queued admission while the replay grows (a livelock before).
  [{ shape: "rows", large: true, capMiB: 256, pressure: "queued", outcome: "complete" }],
  // One 9 MiB value at 32 MiB: fits (refused before, as 24 MiB).
  [{ shape: "wide", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // #70 round 11 review (P1): two 4 MiB + 8 B values in one step, refused at 40 MiB (quoted an
  // 8 MiB arena the dense append never makes).
  [
    {
      shape: "wide",
      large: true,
      capMiB: 40,
      pressure: "none",
      outcome: "complete",
      projected: 2,
    },
  ],
  [{ shape: "deletes", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "index", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "gap", large: true, capMiB: 96, pressure: "holder", outcome: "complete" }],
  [{ shape: "commit", large: true, capMiB: 96, pressure: "holder", outcome: "cancel" }],
  [{ shape: "rows", large: true, capMiB: 96, pressure: "holder", outcome: "crash" }],
  // Round 6: random caps make the fixed ones rarer; a cancel mid-wait, pinned.
  [{ shape: "rows", large: true, capMiB: 96, pressure: "holder", outcome: "cancel" }],
  // Round 6's P1 (the review's wide-retry shape): the backfill's read retried beside a queued
  // admission and beside a holder near its fit (it was refused at 143-175 MiB, its peak 124 MiB:
  // the retry counted the denied attempt's other segment reads, still in flight).
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 147,
      pressure: "queued",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 151,
      pressure: "holder",
      outcome: "complete",
      values: "identical",
    },
  ],
  // Round 6: an ALTER tail beside a queued admission (an unpaid state pin failed it untyped), and
  // deletes of rows sharing 8 KB keys (charged 24 MiB for 0.26 MiB used).
  [{ shape: "alter", large: true, capMiB: 48, pressure: "queued", outcome: "complete" }],
  [{ shape: "sharedDeletes", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // Round 6: a cap just above a denied attempt, where the most that fits is no more than it had:
  // the refusal names that attempt plus one byte (a proven lower bound), not its doubled guess.
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 72,
      pressure: "none",
      outcome: "complete",
      values: "identical",
    },
  ],
  [{ shape: "rows", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // Round 7 (the round-6 review): a backfill over 2,048 one-row groups of 16 KiB beside a queued
  // admission (its read retries gave up after 16 attempts, untyped, at 49-53 MiB); 256 groups of
  // eight 32 KiB rows unpressured and beside a holder at 77 MiB (refused unpressured where it
  // opened beside the holder); a backfill past the row floor beside a queued admission (its key
  // delta and its stored deletions were refused untyped at every cap from 24 to 256 MiB).
  [
    {
      shape: "groups",
      large: true,
      capMiB: 50,
      pressure: "queued",
      outcome: "complete",
      groupRows: 1,
      rowKiB: 16,
    },
  ],
  [
    {
      shape: "groups",
      large: true,
      capMiB: 77,
      pressure: "none",
      outcome: "complete",
      groupRows: 8,
      rowKiB: 32,
    },
  ],
  [
    {
      shape: "groups",
      large: true,
      capMiB: 77,
      pressure: "holder",
      outcome: "complete",
      groupRows: 8,
      rowKiB: 32,
    },
  ],
  [{ shape: "padIndex", large: true, capMiB: 48, pressure: "queued", outcome: "complete" }],
  // Round 8 (the round-7 review): the kitchen tail beside a holder that leaves after 4 s, at 40
  // and 256 MiB (close() threw untyped and 18 MB stayed held), and cancelled while it waits.
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 40,
      pressure: "timed",
      outcome: "complete",
      holderMs: 4000,
    },
  ],
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 256,
      pressure: "timed",
      outcome: "complete",
      holderMs: 4000,
    },
  ],
  [
    {
      shape: "kitchen",
      large: true,
      capMiB: 48,
      pressure: "timed",
      outcome: "cancel",
      holderMs: 1000,
    },
  ],
  [{ shape: "padIndex", large: false, capMiB: 32, pressure: "queued", outcome: "cancel" }],
  // The second review's P1s: one 14 MiB value at 32 MiB (refused asking 31.9 MiB; it peaks at
  // about 17 MiB), and a one-byte row after an 8 MiB value at 28 MiB (refused asking 28 MiB).
  [{ shape: "huge", large: true, capMiB: 32, pressure: "none", outcome: "complete", valueMiB: 14 }],
  [{ shape: "afterFull", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  // #70 round 4's P1: an index build then rows, the backfill's memtable full by bytes when large.
  [{ shape: "indexRows", large: true, capMiB: 32, pressure: "none", outcome: "complete" }],
  [{ shape: "indexRows", large: false, capMiB: 32, pressure: "holder", outcome: "complete" }],
  // #70 round 5: the P1 (a backfill over wide identical rows, refused by the chunk reader at
  // 64 MiB), the P2s (a committed staged transaction beside a holder; composite narrow keys with
  // NULLs) and an index over one value for every row.
  [{ shape: "indexWide", large: true, capMiB: 64, pressure: "none", outcome: "complete" }],
  [{ shape: "indexWide", large: true, capMiB: 96, pressure: "none", outcome: "complete" }],
  [{ shape: "staged", large: true, capMiB: 48, pressure: "holder", outcome: "complete" }],
  // MINNOW_SEED=1: a staged commit beside a queued admission, whose reclaim took the headroom
  // the published view's state pin used (ParseBudgetError, untyped).
  [{ shape: "staged", large: false, capMiB: 256, pressure: "queued", outcome: "cancel" }],
  // MINNOW_SEED=4: the backfill over wide identical rows beside a queued admission. Its read
  // doubled what it asked on each denial, and was refused asking 237 MB at 256 MiB, where its
  // peak is 127 MB; the most that fits is now tried first.
  [
    {
      shape: "indexWide",
      large: true,
      capMiB: 256,
      pressure: "queued",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "keys",
      large: true,
      capMiB: 32,
      pressure: "none",
      outcome: "complete",
      keyColumns: 8,
      keyType: "int",
      nullKeys: true,
    },
  ],
  [
    {
      shape: "keys",
      large: false,
      capMiB: 32,
      pressure: "holder",
      outcome: "complete",
      keyColumns: 3,
      keyType: "text",
      nullKeys: false,
    },
  ],
  // #70 round 9: text keys with 0x00 bytes (each escaped to two), unpressured so every step is
  // admitted its upper bound, which must cover the escapes.
  [
    {
      shape: "keys",
      large: true,
      capMiB: 256,
      pressure: "none",
      outcome: "complete",
      keyColumns: 4,
      keyType: "nul",
      nullKeys: false,
    },
  ],
  // #70 round 9 review: one of 32 columns indexed over 512 rows still in memory, and four of 16
  // under a tight cap.
  [
    {
      shape: "projection",
      large: true,
      capMiB: 256,
      pressure: "none",
      outcome: "complete",
      width: 32,
      projected: 1,
    },
  ],
  [
    {
      shape: "projection",
      large: false,
      capMiB: 32,
      pressure: "queued",
      outcome: "complete",
      width: 16,
      projected: 4,
    },
  ],
  [
    {
      shape: "index",
      large: true,
      capMiB: 96,
      pressure: "none",
      outcome: "complete",
      values: "identical",
    },
  ],
  [
    {
      shape: "indexRows",
      large: true,
      capMiB: 48,
      pressure: "holder",
      outcome: "complete",
      values: "duplicate",
    },
  ],
];

const caseArb: fc.Arbitrary<Case> = fc.record({
  shape: fc.constantFrom(...SHAPES),
  large: fc.boolean(),
  // Round 6: any cap from below the owner's minimum to past most peaks, beside the fixed ones.
  capMiB: fc.oneof(
    { weight: 1, arbitrary: fc.constantFrom(32, 48, 96, 256) },
    { weight: 1, arbitrary: fc.integer({ min: 20, max: 288 }) },
  ),
  pressure: fc.constantFrom<Pressure>("none", "holder", "queued", "timed"),
  holderMs: fc.integer({ min: 20, max: 1500 }),
  outcome: fc.constantFrom<Outcome>("complete", "cancel", "crash"),
  valueMiB: fc.constantFrom(12, 14, 15),
  values: fc.constantFrom<"distinct" | "duplicate" | "identical">(
    "distinct",
    "duplicate",
    "identical",
  ),
  keyColumns: fc.integer({ min: 1, max: 8 }),
  keyType: fc.constantFrom<"int" | "bigint" | "text" | "nul">("int", "bigint", "text", "nul"),
  nullKeys: fc.boolean(),
  groupRows: fc.constantFrom<1 | 8>(1, 8),
  rowKiB: fc.constantFrom<16 | 32>(16, 32),
  width: fc.constantFrom<4 | 16 | 32>(4, 16, 32),
  projected: fc.integer({ min: 1, max: 4 }),
  deleteFraction: fc.constantFrom<0.25 | 0.5 | 0.75 | 1>(0.25, 0.5, 0.75, 1),
  textBytes: fc.constantFrom(4 * MiB + 16, 8 * MiB - 16, 8 * MiB + 16),
  nullFirst: fc.boolean(),
});

/**
 * The last seed's property, until it ends. A test that times out fails, but its property keeps
 * running its current case; the next test waits for it rather than overlap it, since they share
 * this file's spies and hooks (#70 round 12: after seed 112 timed out under load, seed 113 read
 * another run's governor, 26.5 MB "held after close", and nested the admission spy until the
 * stack overflowed). With the property stopping at its next case (the test's signal), the wait
 * is one case at most.
 */
let running: Promise<unknown> = Promise.resolve();
beforeEach(() => running, 1_800_000);

/**
 * The settle of the last case's open (its holder, timer and queued grant), run when the next case
 * starts and after each test. Not a test-end hook per case: vitest keeps those until the test
 * ends, and each reached its case's harness (its disk, model and abandoned write path), so a
 * seed kept every case's, about 80 MB a case (2.2 GB after 27 cases, then out of memory).
 */
const unsettled: Array<() => Promise<void>> = [];
async function settlePrevious(): Promise<void> {
  for (const settle of unsettled.splice(0)) await settle();
}
afterEach(settlePrevious);

for (const seed of seedsFor("next-replay-admission", [0x70, 0x71]))
  it(`replays generated crash tails through the native open (seed ${String(seed)})`, async ({
    signal,
  }) => {
    const reach = createReach("replay admission", REPLAY_ADMISSION_REACH);
    const property = fc.assert(
      fc.asyncProperty(caseArb, async (c) => {
        // A test that timed out stops at its next case (`running`).
        signal.throwIfAborted();
        await settlePrevious();
        reach.beginHistory();
        const fallbacks = ReplayMemoryError.fallbacks;
        // Steps that took their exact charge, as the decision counts them (`#replayStepBounded`).
        const exactSteps = REPLAY_ACTIVITY.fallbacks;
        const { h, model, written } = await writeTail(c, reach);
        const measured = await exactPeak(h);
        const exact = measured.peak;
        // The allocation oracle (testing/replay-allocations.ts): every byte the write owner's
        // accounts allocate while replaying was admitted. A step allocates within its charge in
        // the row account, steps charged 0 and read attempts too (#70 round 7: a backfill's key
        // delta was made in a step charged 0, refused untyped beside a queued admission), and
        // within its prepaid state pin in the metadata account; nothing else allocates outside an
        // admission (the boot minimum's log-scan buffer, a metadata retry).
        for (const step of measured.steps) {
          expect(
            step.used,
            `${c.shape}: a replay ${step.read ? "read" : "step"} allocates within its charge`,
          ).toBeLessThanOrEqual(step.charged);
          expect(step.metadata, `${c.shape}: a step's metadata within its pin`).toBeLessThanOrEqual(
            REPLAY_PIN,
          );
          expect(step.others, `${c.shape}: no commit or merge credit in a step`).toBe(0);
          if (step.charged === 0) reach.reach("a step charged 0");
          if (step.read) reach.reach("a read attempt");
        }
        reach.reach("every step within its charge");
        expect(measured.unadmitted, `${c.shape}: allocated without an admission`).toEqual([]);
        // The heap side (round 8): what replay holds that no account charges, live after a full
        // collection against everything the governor holds, at sampled steps. The round-7 review
        // found a logged commit's body held about 3.3 times over, uncharged (46 MiB for one
        // 15 MiB value), and an index build's every live row id.
        const { heap } = measured;
        // Sampled to the end, whatever stride the oracle reports: its stride doubles after each 16
        // samples from 64, so one of s is reached after 16(s - 64) steps, and the last sample is
        // within steps / 16 + 64 of the last step (#70 round 8 review: 64 samples, the last at
        // step 4,032 of 17,094).
        const steps = measured.steps.length;
        if (steps > 0)
          expect(heap.lastSampled, `${c.shape}: heap sampled near the end`).toBeGreaterThanOrEqual(
            steps - Math.floor(steps / 16) - 64,
          );
        if (measured.steps.length > 4096) reach.reach("heap sampled near the end");
        if (heap.decodes > 0) reach.reach("a heap sample at a decoder's return");
        if (process.env.MINNOW_HEAP_SUMMARY !== undefined)
          (await import("node:fs")).appendFileSync(
            process.env.MINNOW_HEAP_SUMMARY,
            `${String(heap.uncharged)}\t${heap.at}\t${String(measured.steps.length)}\t${JSON.stringify(c)}\n`,
          );
        expect(
          heap.uncharged,
          `${c.shape}: live memory beyond the governor's holdings (${String(heap.live)} live, ${String(heap.charged)} held, at ${heap.at})`,
        ).toBeLessThanOrEqual(c.shape === "groups" ? GROUP_WALK_ALLOWANCE : HEAP_ALLOWANCE);
        if (c.shape === "groups") reach.reach("an index build's heap independent of its groups");
        // Inside a read (round 9 review): what it builds uncharged stays within its unspent
        // admission, but for the collector's noise (its workspace is charged before it exists).
        expect(
          measured.readHeap.excess,
          `${c.shape}: live memory inside a read beyond its charges (at ${measured.readHeap.at})`,
        ).toBeLessThanOrEqual(READ_ALLOWANCE);
        if (measured.readHeap.reads > 0) reach.reach("heap sampled inside reads");
        reach.reach("heap within the governor's holdings");
        reach.reach("nothing unadmitted");
        // A step's charge is the sum of its parts' peaks, which need not coincide; the parts
        // that are not exact are bounded (docs/engine/memory.mdx "Opening after a crash"): the
        // key batch, at most its 1 MiB target and the replaced half, and the ordered-entry
        // leaves, sized for a split of every leaf a step's entries may reach (step-charge.ts
        // `leafBytes`). So N is the exact peak plus at most one step's slack, and the open fits
        // at the smallest cap that holds that (below). A read is charged an estimate (the last
        // read's peak), cut to what fits when it does not, so its slack never raises N. A step
        // charged its cheap upper bound fit at once (write/engine.ts `#replayStepBounded`); at a
        // cap where it must wait, or is refused, it is charged exactly: its slack is its exact
        // charge's (`step.exact`).
        const slack = measured.steps.reduce(
          (most, step) => (step.read ? most : Math.max(most, step.exact - step.used)),
          0,
        );
        // A bound covers what the step stores, as an exact charge does.
        for (const step of measured.steps)
          if (step.bounded)
            expect(
              step.charged,
              `${c.shape}: a bound at least the exact charge`,
            ).toBeGreaterThanOrEqual(step.exact);
        if (measured.steps.some((step) => step.bounded)) reach.reach("a step charged its bound");
        // The exact fallback as its decision recorded it (#70 round 9 review: every step not
        // charged a bound was credited, and none had taken it).
        for (const step of measured.steps)
          if (step.fallback)
            expect(step.charged, `${c.shape}: a fallback charges its exact need`).toBe(step.exact);
        if (measured.steps.some((step) => step.fallback)) reach.reach("a step charged exactly");
        const stated = slackBound(
          written,
          c.shape === "staged"
            ? 1 + (c.large ? 12 : 4)
            : c.shape === "deleteIndexes"
              ? deleteIndexTotal(c)
              : c.shape === "kitchen"
                ? 8
                : c.shape === "alter" || c.shape === "padIndex"
                  ? 3
                  : c.shape === "index" ||
                      c.shape === "indexRows" ||
                      c.shape === "indexWide" ||
                      c.shape === "keys" ||
                      c.shape === "sharedDeletes" ||
                      c.shape === "groups"
                    ? 2
                    : 1,
        );
        expect(slack, `${c.shape}: one step's slack within the stated bound`).toBeLessThanOrEqual(
          stated,
        );
        // What a step is charged, its cheap bound included, and its exact charge (the one a wait
        // or a refusal names) are at most a small factor over what it uses, plus the stated slack
        // (#70 round 11 review, P1: two 4 MiB text rows were quoted 25.2 MB for a step that peaks
        // at 16.8 MB, refusing caps up to 40 MiB; the lead's ruling: a cheap bound too, as a bound
        // other work waits behind: a shared-key delete step was bound at 25.5 MB for 334 KB).
        for (const step of measured.steps)
          if (!step.read)
            for (const [name, quote] of [
              ["charge", step.charged],
              ["exact charge", step.exact],
            ] as const)
              expect(
                quote,
                `${c.shape}: a step's ${name} against its use (${String(step.used)} B)`,
              ).toBeLessThanOrEqual(QUOTE_FACTOR * step.used + stated);
        const controller = new AbortController();
        // A holder: the callback's write is invisible to narrowing.
        const crash = { done: false, backstop: false };
        const watched = watchRefusals();
        const opened = await nativeOpen(
          h,
          c.capMiB,
          c.pressure,
          (release) => {
            reach.reach("replay waited");
            if (c.pressure === "timed") reach.reach("a timed holder left while the open ran");
            if (c.outcome === "cancel") {
              controller.abort(new Error("open cancelled while replaying"));
              // Backstop: an open that ignores its signal would wait for this holder forever.
              // The holder leaves later, and the open must not have completed (checked below).
              setTimeout(() => {
                crash.backstop = true;
                release();
              }, 2000);
            } else if (c.outcome === "crash") {
              crash.done = true;
              // A dead process's steps are not checked: what it does after the power loss
              // (an in-flight read failing, a reopen) is not this open's retry.
              watched.stop();
              h.disk.powerLoss();
              release();
            } else release();
          },
          controller.signal,
          c.holderMs,
        );
        unsettled.push(opened.settle);
        watched.stop();
        // A read attempt that was denied past its admission (its capped budget refused it:
        // write/replay-read-budget.ts) is retried with what it had plus its first refused
        // request (#70 round 7: this watched the last refusal, the engine adds the first); an
        // attempt whose own admission was refused is retried cut to less than it asked, and
        // more than the last denied attempt had (it needs more than that: it could allocate no
        // more). The relation comes from the engine (`ReplayReadBudget.retries`), the numbers
        // from the steps watched: a read may be refused inside and still succeed (a reader that
        // retries an allocation), and that is no denial of the attempt.
        const stepOf = new Map<ReplayReadBudget, WatchedStep>();
        for (const step of watched.steps) if (step.budget !== null) stepOf.set(step.budget, step);
        for (const step of watched.steps) {
          const retry = step.budget?.retries;
          if (retry === undefined || retry === null) continue;
          const previous = stepOf.get(retry.attempt);
          if (previous === undefined) continue;
          if (retry.after === "denied") {
            // The request that failed it (round 8: not a refusal the reader tolerated).
            const fatal = retry.attempt.fatal;
            expect(fatal, `${c.shape}: a denied read was refused`).toBeGreaterThan(0);
            expect(
              step.charged,
              `${c.shape}: a refused read is retried with its need admitted`,
            ).toBeGreaterThanOrEqual(previous.charged + fatal);
            reach.reach("refused read retried");
          } else {
            expect(previous.admissionRefused, `${c.shape}: a cut read was not admitted`).toBe(true);
            expect(step.charged, `${c.shape}: a cut retry asks less`).toBeLessThan(
              previous.charged,
            );
            let floor = -1;
            for (let link: ReplayRetry | null = retry; link !== null; link = link.attempt.retries)
              if (link.after === "denied") {
                floor = Math.max(floor, stepOf.get(link.attempt)?.charged ?? -1);
              }
            expect(
              step.charged,
              `${c.shape}: a capped retry admits more than was denied`,
            ).toBeGreaterThan(floor);
          }
        }
        // It waited at a row-growth wait, or (timed) its holder's timer fired while it ran.
        const waited = (opened.waits?.waits ?? 0) > 0 || opened.timedFired;
        const { error, owner, governor } = opened;
        // A refusal is replay's own, never the open's fallback for a budget refusal that
        // escaped replay (write/engine.ts ReplayMemoryError.fromEscaped): checked here for this
        // open and after the checks below for theirs.
        expect(ReplayMemoryError.fallbacks, `${c.shape}: a budget refusal escaped replay`).toBe(
          fallbacks,
        );
        if (crash.done) {
          // A dead process's open: whatever it did, the store restarts and keeps its log.
          reach.reach("crashed mid-wait");
          await opened.settle();
          if (owner !== null) await owner.close().catch(() => undefined);
          (h.backend as SimBackend).restart();
        } else if (owner !== null) {
          // Opened: with every committed row (checked below), and nothing held after close.
          if (c.outcome === "cancel")
            expect(waited, "an open aborted while its replay waited does not complete").toBe(false);
          if (c.pressure === "holder" && waited) reach.reach("opened beside a temporary holder");
          if (c.pressure === "timed" && waited) reach.reach("opened beside a timed holder");
          if (c.pressure === "queued") reach.reach("opened beside a queued admission");
          await opened.settle();
          await owner.close();
          expect(need(governor).usedBytes, "the closed owner holds nothing").toBe(0);
        } else if (c.outcome === "cancel" && waited) {
          // With its own reason (round 8: a cancel while it waited on metadata rejected with an
          // AggregateError of the abort and a MetadataPressure, and leaked 18 MB).
          expect(error, "the cancelled open rejects with its reason").toBe(
            controller.signal.reason,
          );
          expect(crash.backstop, "it rejects while the holder still holds its room").toBe(false);
          expect(error).not.toBeInstanceOf(ReplayMemoryError);
          reach.reach("cancelled mid-wait");
          await opened.settle();
          await drained(need(governor));
          expect(need(governor).usedBytes, "the cancelled open holds nothing").toBe(0);
        } else if (error instanceof MemoryAdmissionError && !(error instanceof ReplayMemoryError)) {
          // Below the owner's fixed minimum (a store of many indexes at a small cap): the boot is
          // refused, typed (53200), before any replay.
          expect(error).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
          await opened.settle();
          // Refused before the owner's governor served its first admission, or with it held.
          if (governor !== null) {
            await drained(governor);
            expect(governor.usedBytes, "the refused boot holds nothing").toBe(0);
          }
        } else {
          // Refused: typed, N above M, and N a lower bound of what the open needs.
          expect(error, `${c.shape} at ${String(c.capMiB)} MiB`).toBeInstanceOf(ReplayMemoryError);
          const refused = error as ReplayMemoryError;
          expect(refused).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
          expect(refused.bytes, "N exceeds the capacity it was refused at").toBeGreaterThan(
            refused.capacity,
          );
          expect(refused.bytes, "N is within the exact peak of the open").toBeLessThanOrEqual(
            exact + slack + REPLAY_PIN,
          );
          reach.reach("refusal within the exact peak");
          expect(refused.message).toMatch(
            /^Opening this database needs at least (?:[\d.]+ MiB|[\d,]+ bytes) to replay its recently written rows, more than its memory cap allows for them \((?:[\d.]+ MiB|[\d,]+ bytes)\)\. The data is intact; open it with a larger memory cap\.$/,
          );
          reach.reach("refused 53200");
          await opened.settle();
          // As a cancelled open, a refused one may reject before a read it had in flight returns
          // its buffers (a backfill over wide rows); they come back when that read completes.
          await drained(need(governor));
          expect(need(governor).usedBytes, "the refused open holds nothing").toBe(0);
          // Lower bound: a cap whose ordinary capacity is below N refuses too, without pressure
          // and beside a temporary holder (#70 round 7, P2: an open refused at 76 MiB opened
          // there beside a holder, whose loan let the same read need less).
          let below = Math.floor((refused.bytes - MiB) / MiB) * MiB;
          while (ordinary(below) >= refused.bytes) below -= MiB;
          if (ordinary(below) > 16 * MiB)
            for (const pressure of ["none", "holder"] as const) {
              const again = await nativeOpen(h, below / MiB, pressure, (release) => {
                release();
              });
              await again.settle();
              if (again.owner !== null) await again.owner.close();
              // Refused by replay, or (round 6's caps go that low) by the owner's fixed minimum
              // before replay: either is the typed 53200.
              expect(
                again.error,
                `a cap below N (${String(below / MiB)} MiB, ${pressure}) refuses too`,
              ).toBeInstanceOf(MemoryAdmissionError);
              expect(again.error).toMatchObject({ sqlState: "53200" });
              if (again.error instanceof ReplayMemoryError) reach.reach("refusal is a lower bound");
            }
        }
        // Reopens when it fits: at the smallest cap whose ordinary capacity holds the exact peak
        // and at which the owner's fixed minimum is admitted, it opens (a replay refusal there
        // would ask more than the open needs).
        // Round 6: beside the case's competition too (a holder leaves, and a queued admission is
        // served, once the replay waits): the fit holds what the open needs, not what it is lent.
        // Round 7: unpressured and beside a queued admission whatever the case's competition.
        for (const pressure of new Set<Pressure>([c.pressure, "none", "queued"]))
          for (let capMiB = fitCap(exact + slack + REPLAY_PIN); ; capMiB++) {
            const fit = await nativeOpen(h, capMiB, pressure, (release) => {
              release();
            });
            await fit.settle();
            if (fit.owner !== null) {
              await fit.owner.close();
              reach.reach("opened at the exact fit");
              if (pressure === "queued")
                reach.reach("opened at the exact fit beside a queued admission");
              break;
            }
            expect(
              fit.error,
              `${c.shape} at ${String(capMiB)} MiB (${pressure}) holds its exact peak (${String(exact)} B)`,
            ).not.toBeInstanceOf(ReplayMemoryError);
            // Below the owner's fixed minimum: the boot is refused before any replay.
            expect(fit.error, "only the owner's fixed minimum").toBeInstanceOf(
              MemoryAdmissionError,
            );
            expect(capMiB, "the owner's minimum is admitted below 64 MiB").toBeLessThan(64);
          }
        // The log as it was: a generous open finds every committed row.
        await checkRows(h, model);
        reach.reach("every committed row after");
        if (REPLAY_ACTIVITY.fallbacks > exactSteps) reach.reach("a step charged exactly");
        // Every refusal above was replay's own: none came from the open's typed fallback for a
        // budget refusal that escaped replay (write/engine.ts ReplayMemoryError.fromEscaped).
        expect(ReplayMemoryError.fallbacks, `${c.shape}: a budget refusal escaped replay`).toBe(
          fallbacks,
        );
      }),
      {
        seed,
        numRuns: 64,
        endOnFailure: true,
        examples: EXAMPLES,
      },
    );
    running = property.catch(() => undefined);
    await property;
    reach.assertReached();
    // 64 histories and the pinned ones, each opened at several caps: round 12's tails (a delete
    // of 524,288 durable rows, several wide values a step) took a seed past 900 s at load 45.
  }, 1_800_000);

/**
 * A replay that fits is not refused (review of #70, P1/P3). One 9 MiB value replays into one
 * 16 MiB arena (a single row resizes its arena once: write/columns.ts `#putBytes`), and recovery
 * keeps only the log appender's header of the commit window. It was refused at 28 MiB, asking
 * 27.9 MiB (a 1-row step charged a doubling overlap it never makes) or 27.8 MiB (the whole 6 MiB
 * commit window held through recovery). Since #70 round 8 replay also charges the value's copies
 * (its logged frames, their concatenation, its decoded vector), which it held uncharged: the
 * decoded value and its arena are live at once, so it needs about 29 MiB (refused at 33 MiB, with
 * 28.9 MiB asked) and opens at 34 MiB.
 */
it("replays one 9 MiB value at a 34 MiB cap", async () => {
  // writeTail records its shape; this pinned case asserts no reach.
  const reach = createReach("replay admission (pinned)", REPLAY_ADMISSION_REACH);
  reach.beginHistory();
  const { h, model } = await writeTail(
    { shape: "wide", large: true, capMiB: 34, pressure: "none", outcome: "complete" },
    reach,
  );
  const opened = await nativeOpen(h, 34, "none", (release) => {
    release();
  });
  expect(opened.error, "the open completes").toBeNull();
  const owner = need(opened.owner);
  expect(owner.governor.peakBytes).toBeLessThanOrEqual(
    owner.governor.capBytes - owner.governor.reserveBytes,
  );
  await opened.settle();
  await owner.close();
  await checkRows(h, model);
}, 120_000);

/**
 * The second review of #70: two tails that fit were refused. One 14 MiB value replays into one
 * 16 MiB arena; it was charged twice the value (28 MiB) for the arena and refused at 32 MiB,
 * asking 31.9 MiB. Since #70 round 8 its decoded vector is charged too (held uncharged before),
 * and it is live beside the arena: it is refused at 38 MiB (33.9 MiB asked) and opens at 39 MiB.
 * A one-byte row after an 8 MiB value (a memtable full by bytes, its arena exactly full) was
 * charged a doubling of that arena, which only a row stored there makes, and refused at 28 MiB,
 * asking 28 MiB. Both open at those caps, within the cap less its reserve.
 */
for (const [name, c] of [
  ["one 14 MiB value at a 39 MiB cap", { shape: "huge", large: true, capMiB: 39, valueMiB: 14 }],
  [
    "a one-byte row after a full memtable at a 28 MiB cap",
    { shape: "afterFull", large: true, capMiB: 28 },
  ],
] as const)
  it(`replays ${name}`, async () => {
    const reach = createReach("replay admission (pinned)", REPLAY_ADMISSION_REACH);
    reach.beginHistory();
    const { h, model } = await writeTail({ ...c, pressure: "none", outcome: "complete" }, reach);
    const opened = await nativeOpen(h, c.capMiB, "none", (release) => {
      release();
    });
    expect(opened.error, "the open completes").toBeNull();
    const owner = need(opened.owner);
    expect(owner.governor.peakBytes).toBeLessThanOrEqual(
      owner.governor.capBytes - owner.governor.reserveBytes,
    );
    await opened.settle();
    await owner.close();
    await checkRows(h, model);
  }, 120_000);

/**
 * The open's signal reaches the open's own metadata waits (#70 round 4 review, P2): the write
 * owner's metadata minimum (`#prepareMinimum`), `#load`'s metadata retries, `#rememberIndex` and
 * the replay's column mappings. Before, they waited on the metadata budget's own growth, which no
 * signal ends: an open aborted while its minimum waited for a temporary reader rejected only when
 * the reader left (1.5 s here). A reader holding every free byte makes the open's minimum wait;
 * the open is aborted at once and must reject before the reader leaves.
 */
it("cancels an open whose metadata minimum waits, through the open's signal", async () => {
  const h = new Harness("relaxed", "sim", 2);
  const path = await h.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("m", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  await autocommit(path, (s) => s.table(t).insert(batch(ints([1])), null));
  await h.close();
  let reader: Grant | null = null;
  const controller = new AbortController();
  const events: string[] = [];
  let backstop: ReturnType<typeof setTimeout> | undefined;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const admitGroup = Governor.prototype.admitGroup;
  const admitting = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
    this: Governor,
    options,
  ) {
    if (options.label === `${GROWTH} metadata` && reader !== null) {
      events.push("metadata growth waits");
      queueMicrotask(() => {
        controller.abort(new Error("open cancelled"));
        // Backstop: an open that ignores its signal waits for this reader to leave.
        backstop = setTimeout(() => {
          events.push("reader leaves");
          reader?.close();
          reader = null;
        }, 1500);
      });
    }
    return admitGroup.call(this, options);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const prepare = WriteCredits.prototype.prepareMetadata;
  let first = true;
  const preparing = vi
    .spyOn(WriteCredits.prototype, "prepareMetadata")
    .mockImplementation(function (this: WriteCredits, bytes, ...rest) {
      if (!first) return prepare.call(this, bytes, ...rest);
      first = false;
      // The minimum's first preparation: a temporary reader takes every free byte, and the
      // minimum asks 12 MiB, so its growth must wait for the reader.
      const governor = this.governor;
      reader = governor.tryAdmit({
        label: "temporary reader",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      });
      return prepare.call(this, 12 * MiB, ...rest);
    });
  let error: unknown = null;
  try {
    const owner = await openNativeOwner({
      backend: h.backend,
      memoryLimitBytes: 64 * MiB,
      signal: controller.signal,
    });
    await owner.close();
  } catch (caught) {
    error = caught;
    events.push("rejected");
  } finally {
    admitting.mockRestore();
    preparing.mockRestore();
    clearTimeout(backstop);
    (reader as Grant | null)?.close();
  }
  expect(error, "the aborted open rejects").toBeInstanceOf(Error);
  expect((error as Error).message).toBe("open cancelled");
  expect(events, "it rejects while the reader still holds its room").toEqual([
    "metadata growth waits",
    "rejected",
  ]);
}, 60_000);

/**
 * A metadata wait inside replay ends with the open's signal too (#70 round 5 review, P3): the
 * state pin a replay step prepays (`#replayStep`'s `prepareMetadata`) waits for a temporary
 * reader holding every free byte; the open is aborted at once and must reject before the reader
 * leaves.
 */
it("cancels an open whose replay step's metadata waits, through the open's signal", async () => {
  const h = new Harness("relaxed", "sim", 2, undefined, {
    beforeFlushPublish: () => new Promise<never>(() => undefined),
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  const path = await h.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("m", [column("id", INT, false)]),
        })
      ).id ?? 0;
  });
  await autocommit(path, (s) => s.table(t).insert(batch(ints([1])), null));
  await h.abandon();
  let reader: Grant | null = null;
  const controller = new AbortController();
  const events: string[] = [];
  let backstop: ReturnType<typeof setTimeout> | undefined;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const admitGroup = Governor.prototype.admitGroup;
  const admitting = vi.spyOn(Governor.prototype, "admitGroup").mockImplementation(function (
    this: Governor,
    options,
  ) {
    if (options.label === `${GROWTH} metadata` && reader !== null) {
      events.push("metadata growth waits");
      queueMicrotask(() => {
        controller.abort(new Error("open cancelled"));
        backstop = setTimeout(() => {
          events.push("reader leaves");
          reader?.close();
          reader = null;
        }, 1500);
      });
    }
    return admitGroup.call(this, options);
  });
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const prepare = WriteCredits.prototype.prepareMetadata;
  let armed = true;
  const preparing = vi
    .spyOn(WriteCredits.prototype, "prepareMetadata")
    .mockImplementation(function (this: WriteCredits, bytes, ...rest) {
      // A replay step's prepaid pin: a reader takes every free byte, and it asks 12 MiB.
      if (!armed || bytes !== REPLAY_PIN) return prepare.call(this, bytes, ...rest);
      armed = false;
      const governor = this.governor;
      reader = governor.tryAdmit({
        label: "temporary reader",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      });
      return prepare.call(this, 12 * MiB, ...rest);
    });
  let error: unknown = null;
  try {
    const owner = await openNativeOwner({
      backend: h.backend,
      memoryLimitBytes: 64 * MiB,
      signal: controller.signal,
    });
    await owner.close();
  } catch (caught) {
    error = caught;
    events.push("rejected");
  } finally {
    admitting.mockRestore();
    preparing.mockRestore();
    clearTimeout(backstop);
    (reader as Grant | null)?.close();
  }
  expect(armed, "a replay step prepared its pin").toBe(false);
  expect(error, "the aborted open rejects").toBeInstanceOf(Error);
  expect((error as Error).message).toBe("open cancelled");
  expect(events, "it rejects while the reader still holds its room").toEqual([
    "metadata growth waits",
    "rejected",
  ]);
}, 60_000);
