/**
 * Deletion marks replayed at open are charged while they live, measured against the heap (the #70
 * round 12 review's `memory-marks` and `sparse-marks` probes, kept as regressions).
 *
 * - Deletes of rows still in a replayed memtable: the memtable's marks were a `Map` no grant saw
 *   (29.6 MB beside 1,048,576 deletes). They are a `MarkTable` charged to the write path's grant.
 * - Partial deletes across many durable groups: priced at 32 B a mark, `Map`s just past a growth
 *   point held 25 MB more than they paid for. Each group's marks are a `MarkTable` that charges
 *   each resize before it allocates.
 * - A version's replay step descriptors (#70 round 17 gate, P3-2): charged `stepBytes` with
 *   their mapping entry, which left small tables up to about 300 B short.
 *
 * Law: memory/governor.ts rule 2 (an owner keeps a charge for as long as it keeps the memory).
 * Each case samples live memory (testing/replay-heap.ts) against what the write path's grants
 * hold, from the first mark replayed to the last: the gap stays within 8 MiB, the review's bound.
 */
import { expect, it } from "vitest";
import type { TableDef } from "../access/catalog.js";
import type { Vector } from "../vector/vector.js";
import { openNativeOwner } from "../owner/native-boot.js";
import { WriteCredits } from "../write/credits.js";
import { WritePathImpl } from "../write/engine.js";
import type { MarkTable } from "../write/mark-table.js";
import { need } from "../write/bytes.js";
import { stepBytes } from "../write/replay-columns.js";
import { GroupDeletes } from "../write/state.js";
import { coarseTable, type StepTable } from "../write/step-charge.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  tableInput,
  TEXT,
} from "../write/test-support.js";
import { liveBytes, simDiskBytes } from "./replay-heap.js";

const CHUNK = 2048;

/** Live memory beside what the write path's grants hold in use, from a first reading on. */
function sampler(harness: Harness, credits: () => WriteCredits | undefined) {
  const reading = () => {
    const c = credits();
    if (c === undefined) throw new Error("the write path's credits");
    const idle = [c.rows, c.metadata, c.commits, c.merge].reduce(
      (sum, grant) => sum + grant.held - grant.allocated - grant.loaned,
      0,
    );
    return {
      live: liveBytes() - simDiskBytes(harness.disk),
      charged: c.governor.usedBytes - idle,
    };
  };
  let initial: { live: number; charged: number } | undefined;
  let gap = 0;
  return {
    start: () => (initial ??= reading()),
    sample: () => {
      const first = initial ?? reading();
      const now = reading();
      gap = now.live - first.live - (now.charged - first.charged);
    },
    get gap() {
      return gap;
    },
  };
}

async function populate(harness: Harness): Promise<{ table: number; path: WritePathImpl }> {
  const path = await harness.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("i", INT)], { primaryKey: null }),
        })
      ).id ?? 0;
  });
  return { table, path };
}

function positionsOf(path: WritePathImpl, table: number, per: (rows: number) => number): number[] {
  const pin = path.pin();
  try {
    const view = pin.table(table, { budget: { allocate: () => true, free: () => undefined } });
    if (view instanceof Promise) throw new Error("a resident view");
    return view.segments.flatMap((g) =>
      Array.from({ length: per(g.rowCount) }, (_, i) => g.index * 65536 + i),
    );
  } finally {
    pin.release();
  }
}

/** Every power of two from 32,768 marks, and the last. */
const sampled = (count: number, total: number): boolean =>
  count >= 32768 && ((count & (count - 1)) === 0 || count === total);

it("charges the deletion marks of rows still in replayed memtables", async () => {
  const n = 524288;
  let holding = false;
  const harness = new Harness("strict", "sim", undefined, undefined, {
    beforeFlushPublish: () => (holding ? new Promise(() => undefined) : Promise.resolve()),
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const { table, path } = await populate(harness);
  // The memtables never publish: every row and every delete stays in the log, in memtables.
  holding = true;
  const values = batch(ints(Array.from({ length: CHUNK }, (_, i) => i)));
  for (let i = 0; i < n; i += CHUNK)
    await autocommit(path, (s) => s.table(table).insert(values, null));
  const positions = positionsOf(path, table, (rows) => rows);
  expect(positions).toHaveLength(n);
  for (let i = 0; i < n; i += CHUNK)
    await autocommit(path, (s) =>
      s.table(table).delete(batch(locators(positions.slice(i, i + CHUNK), table)), null),
    );
  await harness.abandon();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in `finally`, called with `this`
  const liveMemtable = WritePathImpl.prototype.liveMemtable;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in `finally`, called with `this`
  const open = WriteCredits.open;
  let credits: WriteCredits | undefined;
  const heap = sampler(harness, () => credits);
  let count = 0;
  WriteCredits.open = async function (...args: Parameters<typeof open>) {
    return (credits = await open.apply(this, args));
  };
  const seen = new WeakSet<MarkTable>();
  WritePathImpl.prototype.liveMemtable = function (
    this: WritePathImpl,
    ...args: Parameters<typeof liveMemtable>
  ) {
    const result = liveMemtable.apply(this, args);
    const marks = result.memtable.deletions;
    if (!seen.has(marks)) {
      seen.add(marks);
      const set = marks.set.bind(marks);
      marks.set = (position: number, seq: number) => {
        heap.start();
        set(position, seq);
        if (sampled(++count, n)) heap.sample();
        return marks;
      };
    }
    return result;
  };
  try {
    // 32 MiB: at 24 MiB the open is refused typed, as it needs 21.4 MiB with the marks charged.
    const db = await openNativeOwner({ backend: harness.backend, memoryLimitBytes: 32 << 20 });
    await db.close();
    expect(db.governor.usedBytes).toBe(0);
    expect(count, "marks replayed").toBe(n);
    expect(heap.gap, "live beyond charged").toBeLessThanOrEqual(8 << 20);
  } finally {
    WritePathImpl.prototype.liveMemtable = liveMemtable;
    WriteCredits.open = open;
  }
}, 600_000);

it("charges partially occupied durable groups' deletion marks", async () => {
  const n = 2097152;
  let holding = false;
  const harness = new Harness("strict", "sim", 65536, undefined, {
    beforeFlushPublish: () => (holding ? new Promise(() => undefined) : Promise.resolve()),
    merges: { mode: "off" },
    logRecycleBytes: 1 << 30,
  });
  const { table, path } = await populate(harness);
  const values = batch(ints(Array.from({ length: CHUNK }, (_, i) => i)));
  for (let i = 0; i < n; i += CHUNK)
    await autocommit(path, (s) => s.table(table).insert(values, null));
  await path.quiesce();
  await path.recycleLog();
  // Just over half of each group: each group's marks sit just past a growth point.
  const positions = positionsOf(path, table, (rows) => Math.min(rows, Math.floor(rows / 2) + 1));
  expect(positions.length).toBeGreaterThan(n / 2);
  holding = true;
  for (let i = 0; i < positions.length; i += CHUNK)
    await autocommit(path, (s) =>
      s.table(table).delete(batch(locators(positions.slice(i, i + CHUNK), table)), null),
    );
  await harness.abandon();
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in `finally`, called with `this`
  const add = GroupDeletes.prototype.add;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- restored in `finally`, called with `this`
  const open = WriteCredits.open;
  let credits: WriteCredits | undefined;
  const heap = sampler(harness, () => credits);
  let count = 0;
  WriteCredits.open = async function (...args: Parameters<typeof open>) {
    return (credits = await open.apply(this, args));
  };
  GroupDeletes.prototype.add = function (this: GroupDeletes, ...args: Parameters<typeof add>) {
    heap.start();
    add.apply(this, args);
    if (sampled(++count, positions.length)) heap.sample();
  };
  try {
    const db = await openNativeOwner({ backend: harness.backend, memoryLimitBytes: 128 << 20 });
    await db.close();
    expect(db.governor.usedBytes).toBe(0);
    expect(count, "marks replayed").toBe(positions.length);
    expect(heap.gap, "live beyond charged").toBeLessThanOrEqual(8 << 20);
  } finally {
    GroupDeletes.prototype.add = add;
    WriteCredits.open = open;
  }
}, 600_000);

/**
 * A version's step descriptors (write/engine.ts `#replayStepTables`) live as long as its mapping
 * entry, which charges them `stepBytes` (#70 round 17 gate, P3-2). Law: memtable rule 2
 * (write/memtable.ts), every buffer is charged before it exists. The same objects, rebuilt as the
 * engine builds them and retained 1,000 times after full collections (`liveBytes`), hold at most that charge, for
 * one column through 1,024 and no index through 32.
 */
it.each([
  [1, 0, 0],
  [4, 1, 1],
  [16, 4, 2],
  [64, 32, 4],
  [1024, 0, 0],
  [1024, 8, 2],
] as const)(
  "charges a version's step descriptors what they retain (%i columns, %i indexes)",
  (width, indexCount, keyColumns) => {
    const def = {
      id: 1,
      schemaVersion: 1,
      columns: Array.from({ length: width }, (_, c) => ({
        ...column(`c${String(c)}`, c % 2 === 0 ? TEXT : INT),
        id: c + 1,
      })),
      indexes: Array.from({ length: indexCount }, (_, i) => ({
        id: 1000 + i,
        tableId: 1,
        columnIds: Array.from({ length: keyColumns }, (_, k) => ((i + k) % width) + 1),
        unique: false,
        role: "secondary",
      })),
    } as unknown as TableDef;
    // As `#replayStepTables` builds them: the positions map, the invalid set, the key holder, four
    // step tables sharing one table copy, and the coarse table.
    const build = () => {
      const positions = new Map(def.columns.map((c, at) => [c.id, at]));
      const invalid = new Set(
        def.indexes.filter((index) => index.invalid === true).map((i) => i.id),
      );
      const keys = { indexed: [] as Vector[] };
      const step: StepTable = {
        def: { ...def, indexes: def.indexes },
        invalid: (indexId) => invalid.has(indexId),
        live: () => undefined,
        memtableRows: undefined,
        replay: true,
        key: (_, columnId) => need(keys.indexed[positions.get(columnId) ?? -1]),
      };
      const fresh: StepTable = { ...step, live: () => undefined };
      const coarse = coarseTable(step, (columnId) => {
        const position = positions.get(columnId) ?? -1;
        return { position, type: need(def.columns[position]).type };
      });
      return {
        def,
        catalog: null,
        state: null,
        physicalDef: def,
        keys,
        step,
        fresh,
        boundStep: { ...step, bound: true },
        boundFresh: { ...fresh, bound: true },
        coarse,
      };
    };
    build();
    // Other work only adds to a measurement: the least of three.
    let retained = Infinity;
    for (let rep = 0; rep < 3; rep++) {
      const kept: unknown[] = [];
      const before = liveBytes();
      for (let k = 0; k < 1000; k++) kept.push(build());
      retained = Math.min(retained, (liveBytes() - before) / kept.length);
    }
    expect(retained, "the descriptors retain something").toBeGreaterThan(0);
    expect(retained, "the descriptors within their charge").toBeLessThanOrEqual(stepBytes(def));
  },
);
