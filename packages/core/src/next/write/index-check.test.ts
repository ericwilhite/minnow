/**
 * `checkIntegrity` compares every index with its table's rows (write/index-check.ts): what it
 * finds, what it reads to find it, and what it gives back, however it ends.
 *
 * Law: `CorruptIndexReport` (access/write-path.ts). The index must hold one (key, row id) entry
 * for each live row whose key columns are all non-null, and no other. Missing entries are the
 * rows' that the index lacks, orphans the index's that the rows lack. The model below is those two
 * set differences, kept by the test as it damages the index. The work law is the one of a merge
 * of sorted inputs: a page of the table is read a fixed number of times, whatever the keys' order.
 *
 * testing/index-build-memory.test.ts checks an index larger than the memory cap.
 */
import fc from "fast-check";
import { afterEach, describe, expect, it, vi } from "vitest";
import { createReach, INDEX_CHECK_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import type { IntegrityReport } from "../access/write-path.js";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import type { Grant } from "../memory/governor.js";
import { StoreQuotaError } from "../storage-errors.js";
import type { BlobRef } from "../storage/extents.js";
import { taskClock } from "../task.js";
import { need } from "./bytes.js";
import { WritePathImpl } from "./engine.js";
import { SORT_FAN_IN } from "./index-check.js";
import { isBudgetRefusal } from "./memory-read.js";
import { StreamingRangeCursor } from "./range-cursor.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  tableInput,
  TEXT,
  texts,
  watchGrants,
} from "./test-support.js";

afterEach(() => {
  vi.restoreAllMocks();
});

const encoder = new TextEncoder();
const SORT = "checkIntegrity sort",
  PIECE = "index build piece",
  MERGE = "index build merge";

interface Shape {
  readonly rows: number;
  /** Rows a memtable, and so a flushed group, holds. */
  readonly group: number;
  /** Distinct keys, about; every row its own when null. */
  readonly keys: number | null;
  readonly nulls: boolean;
  readonly composite: boolean;
  readonly unique: boolean;
  readonly serial: boolean;
  /** Bytes a piece of the sort holds. */
  readonly bound: number;
  readonly deletes: boolean;
  /** Deleted rows whose entries the index keeps. */
  readonly kept: number;
  readonly flushed: boolean;
  readonly seed: number;
}

const SHAPE: Shape = {
  rows: 4_000,
  group: 512,
  keys: null,
  nulls: false,
  composite: false,
  unique: false,
  serial: false,
  bound: 32 * 1024 * 1024,
  deletes: false,
  kept: 0,
  flushed: true,
  seed: 1,
};

const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString("hex");
const minus = (a: ReadonlySet<string>, b: ReadonlySet<string>) =>
  [...a].filter((entry) => !b.has(entry)).length;

/** The index key of a row, by the encoder's one-tuple form. */
const keyBytes = (k: string | null, n?: number) =>
  encodeEqualityKey([
    { type: TEXT, value: k === null ? null : encoder.encode(k) },
    ...(n === undefined ? [] : [{ type: INT, value: n }]),
  ]);

/** `t (id, k, n)` with the index `t_k` on `k`, or on `(k, n)`, and a memtable still open. */
async function setUp(shape: Shape) {
  vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(shape.bound);
  const random = mulberry32(shape.seed);
  const harness = new Harness("strict", "memory", shape.group, undefined, {
    merges: { mode: "off" },
  });
  /** What every check so far was granted. */
  const grants: Grant[] = [];
  watchGrants(harness.governor, (grant) => {
    if (grant.label.startsWith("checkIntegrity")) grants.push(grant);
  });
  const path = await harness.open();
  let t = 0,
    indexId = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("k", TEXT), column("n", INT)]),
        })
      ).id ?? 0;
    const columns = need(path.catalog.table(t) ?? s.catalog.table(t)).columns;
    const columnIds = [need(columns[1]).id, ...(shape.composite ? [need(columns[2]).id] : [])];
    indexId =
      (
        await s.changeCatalog({
          kind: "createIndex",
          index: {
            tableId: t,
            name: "t_k",
            columnIds,
            unique: shape.unique,
            role: "secondary",
          },
        })
      ).id ?? 0;
  });
  const keyOf = (id: number): string | null => {
    if (shape.nulls && random() < 0.1) return null;
    if (shape.serial) return `k${String(id).padStart(8, "0")}`;
    if (shape.keys !== null) return `k${String(Math.floor(random() * shape.keys))}`;
    return `${String(Math.floor(random() * 1e9))}-${String(id)}`;
  };
  const insert = (from: number, to: number) => {
    const ids = Array.from({ length: to - from }, (_, k) => from + k);
    return autocommit(path, (s) =>
      s
        .table(t)
        .insert(batch(ints(ids), texts(ids.map(keyOf)), ints(ids.map((id) => id % 7))), null),
    );
  };
  for (let from = 0; from < shape.rows; from += 500)
    await insert(from, Math.min(shape.rows, from + 500));
  if (shape.flushed) await path.quiesce();
  /** Entries of deleted rows that the index keeps: their tombstones are taken back. */
  const kept: Array<{ readonly rowId: number; readonly key: Uint8Array }> = [];
  const read = async () => {
    const view = path.pin({ label: "model" });
    try {
      const table = view.internalTable(t);
      return (await locatedRowsOf(view, t)).map(({ locator, values }) => ({
        locator,
        rowId: table.rowId(locator),
        nulls: values[1] === null || (shape.composite && values[2] === null),
        key: keyBytes(
          values[1] as string | null,
          shape.composite ? (values[2] as number) : undefined,
        ),
      }));
    } finally {
      view.release();
    }
  };
  if (shape.deletes) {
    const deleted = (await read()).filter(() => random() < 0.2).slice(0, 500);
    if (deleted.length > 0)
      await autocommit(path, (s) =>
        s.table(t).delete(
          batch(
            locators(
              deleted.map((row) => row.locator),
              t,
            ),
          ),
          null,
        ),
      );
    const view = path.pin({ label: "damage" });
    try {
      const delta = view.internalTable(t).tableView.memtables.at(-1)?.deltas.get(indexId);
      while (delta !== undefined && kept.length < shape.kept) {
        const last = delta.entryCount - 1;
        if (last < 0 || !delta.isTombstone(last)) break;
        const rowId = delta.rowId(last);
        kept.push({ rowId, key: need(deleted.find((row) => row.rowId === rowId)).key });
        delta.pop(last);
      }
    } finally {
      view.release();
    }
  }
  // The memtable the damage goes into.
  await insert(shape.rows, shape.rows + 3);
  const rows = await read();
  const entry = (key: Uint8Array, rowId: number) => `${hex(key)}/${String(rowId)}`;
  const wanted = new Set(rows.filter((row) => !row.nulls).map((row) => entry(row.key, row.rowId)));
  const held = new Set([...wanted, ...kept.map(({ key, rowId }) => entry(key, rowId))]);
  const dropped = new Set<string>();
  /** Changes one entry of the index alone, in the store and in the model. */
  const change = (key: Uint8Array, rowId: number, removed: boolean) => {
    // A tombstone is final (a row's id is never given to another row), and an entry held twice
    // is not in the model.
    if (dropped.has(entry(key, rowId)) || held.has(entry(key, rowId)) !== removed) return;
    const view = path.pin({ label: "damage" });
    try {
      const memtable = need(view.internalTable(t).tableView.memtables.at(-1));
      const delta = need(memtable.deltas.get(indexId));
      delta.add(key, 0, key.length, rowId, path.appliedLsn, removed);
    } finally {
      view.release();
    }
    if (removed) {
      held.delete(entry(key, rowId));
      dropped.add(entry(key, rowId));
    } else held.add(entry(key, rowId));
  };
  return {
    grants,
    shape,
    harness,
    path,
    t,
    indexId,
    rows,
    kept,
    holds: (key: Uint8Array, rowId: number) => held.has(entry(key, rowId)),
    random,
    wanted,
    held,
    change,
  };
}
type Store = Awaited<ReturnType<typeof setUp>>;

/** Refuses the check's sort all memory, from its first use of what it was granted. */
function refuseSort({ harness }: Store) {
  const { governor } = harness;
  const admit = governor.admit.bind(governor);
  return vi
    .spyOn(governor, "admit")
    .mockImplementation(async (options) => withoutSort(await admit(options)));
}
function withoutSort(grant: Grant): Grant {
  if (grant.label === SORT) grant.allocate = () => false;
  return grant;
}

/** Runs the check, counting what it asks the extent space for and which runs it writes. */
async function watched(store: Store, sortRefused = false) {
  const { harness, path } = store;
  const { governor, space } = harness;
  const asked = new Map<string, number>();
  let counting = false;
  /** Where the sort's own runs are. */
  const sorted = new Set<number>();
  const count = (ref: BlobRef) => {
    if (!counting || sorted.has(ref.extent.offset)) return;
    const blob = `${String(ref.extent.offset)}+${String(ref.offset)}`;
    asked.set(blob, (asked.get(blob) ?? 0) + 1);
  };
  const writes: string[] = [];
  const read = space.read.bind(space),
    peek = space.peek.bind(space),
    beginWrite = space.beginWrite.bind(space),
    admit = governor.admit.bind(governor);
  const spies = [
    // From here on it reads tables and indexes; before, the space audits itself.
    vi.spyOn(governor, "admit").mockImplementation(async (options) => {
      counting ||= options.label === "checkIntegrity";
      const grant = await admit(options);
      return sortRefused ? withoutSort(grant) : grant;
    }),
    vi.spyOn(space, "read").mockImplementation((refs, options) => {
      refs.forEach(count);
      return read(refs, options);
    }),
    vi.spyOn(space, "peek").mockImplementation((ref) => {
      const bytes = peek(ref);
      if (bytes !== null) count(ref);
      return bytes;
    }),
    vi.spyOn(space, "beginWrite").mockImplementation((label, options) => {
      writes.push(label);
      const writer = beginWrite(label, options);
      if (!label.startsWith("index build")) return writer;
      const open = writer.open.bind(writer);
      writer.open = (capacity) => {
        const builder = open(capacity);
        const seal = builder.seal.bind(builder);
        builder.seal = async () => {
          const sealed = await seal();
          if (sealed !== null) sorted.add(sealed.extent.offset);
          return sealed;
        };
        return builder;
      };
      return writer;
    }),
  ];
  try {
    const report = await path.checkIntegrity();
    const wrote = (kind: string) => writes.filter((label) => label.startsWith(kind)).length;
    return {
      report,
      /** The most times one blob of the store was asked for. */
      most: Math.max(0, ...asked.values()),
      pieces: wrote(PIECE),
      merges: wrote(MERGE),
    };
  } finally {
    for (const spy of spies) spy.mockRestore();
  }
}

/** The work of the check, once its report is the model's; a check without the sort has the same. */
async function agreed(store: Store) {
  const work = await watched(store);
  expectModel(store, work.report);
  expectModel(store, (await watched(store, true)).report);
  return work;
}

/**
 * No check before holds anything: each of its grants is closed, with nothing charged to it, no
 * writer has extents, and the audit finds every other extent in a root or free.
 */
async function expectNothingHeld({ grants, harness }: Store): Promise<void> {
  for (const grant of grants.splice(0))
    expect([grant.label, grant.allocated, grant.held]).toEqual([grant.label, 0, 0]);
  await harness.path.quiesce();
  await harness.space.audit();
  expect(harness.space.stats.writerBytes).toBe(0);
}

/** From here on, the store returns `offset`'s byte of its data changed. */
function damageAt({ harness }: Store, offset: number): void {
  const { backend } = harness;
  const open = backend.open.bind(backend);
  vi.spyOn(backend, "open").mockImplementation(async (lease) => {
    const session = await open(lease);
    const flip = (at: number, bytes: Uint8Array) => {
      if (offset >= at && offset < at + bytes.length)
        bytes[offset - at] = (bytes[offset - at] ?? 0) ^ 0xff;
    };
    const readData = session.readData.bind(session);
    vi.spyOn(session, "readData").mockImplementation(async (ranges) => {
      const parts = (await readData(ranges)).map((part) => part.slice());
      for (const [k, part] of parts.entries()) flip(need(ranges[k]).offset, part);
      return parts;
    });
    const readDataInto = session.readDataInto.bind(session);
    vi.spyOn(session, "readDataInto").mockImplementation(async (at, target, options) => {
      await readDataInto(at, target, options);
      flip(at, target);
    });
    return session;
  });
}

/** What each kind of damage adds to the report, done once to a sound index. */
const DAMAGE: Record<
  string,
  { readonly missing: number; readonly orphans: number; do(store: Store): void }
> = {
  "a missing entry": {
    missing: 1,
    orphans: 0,
    do(store) {
      const row = pick(store);
      if (row !== undefined) store.change(row.key, row.rowId, true);
    },
  },
  "an extra entry": {
    missing: 0,
    orphans: 1,
    do(store) {
      const row = pick(store);
      if (row !== undefined) store.change(ghost(store), row.rowId, false);
    },
  },
  "an entry of a wrong row": {
    missing: 1,
    orphans: 1,
    do(store) {
      const row = pick(store),
        other = pick(store, row?.key);
      if (row === undefined || other === undefined) return;
      store.change(row.key, row.rowId, true);
      store.change(row.key, other.rowId, false);
    },
  },
  "an entry with a wrong key": {
    missing: 1,
    orphans: 1,
    do(store) {
      const row = pick(store);
      if (row === undefined) return;
      store.change(row.key, row.rowId, true);
      store.change(ghost(store), row.rowId, false);
    },
  },
  "a second row under a key": {
    missing: 0,
    orphans: 1,
    do(store) {
      const row = pick(store),
        other = pick(store, row?.key);
      if (row !== undefined && other !== undefined) store.change(row.key, other.rowId, false);
    },
  },
  "an entry of a null key": {
    missing: 0,
    orphans: 1,
    do(store) {
      const row = store.rows.find((each) => each.nulls);
      if (row !== undefined) store.change(row.key, row.rowId, false);
    },
  },
};

/** A row the index still holds, at random; not one with the key `except`. */
function pick(store: Store, except?: Uint8Array) {
  const other = except === undefined ? null : hex(except);
  const rows = store.rows.filter(
    (row) => !row.nulls && store.holds(row.key, row.rowId) && hex(row.key) !== other,
  );
  return rows[Math.floor(store.random() * rows.length)];
}

/** A key of no row, below, among or above theirs. */
function ghost({ random, shape }: Store): Uint8Array {
  const text = `${["!", "5", "kz", "~"][Math.floor(random() * 4)] ?? ""}ghost${String(random())}`;
  return keyBytes(text, shape.composite ? 3 : undefined);
}

const realClock = taskClock.now;
let now = realClock();
/** Tasks `check` takes when each question it asks the clock finds its turn over. */
const tasks = async (check: () => Promise<unknown>, abort?: { at: number; stop(): void }) => {
  const before = taskClock.epoch;
  now = Math.max(now, realClock());
  taskClock.now = () => {
    if (taskClock.epoch - before === abort?.at) abort.stop();
    return (now += 1);
  };
  try {
    await check();
  } finally {
    taskClock.now = realClock;
    taskClock.begin();
  }
  return taskClock.epoch - before;
};

const missing = (store: Store) => minus(store.wanted, store.held);
const orphans = (store: Store) => minus(store.held, store.wanted);

/** Whether a unique index holds one key twice: no scan of it can go on past the second. */
function repeats({ shape, held }: Store): boolean {
  const keys = [...held].map((entry) => entry.slice(0, entry.indexOf("/")));
  return shape.unique && new Set(keys).size < keys.length;
}

/** The report is the model's: the two set differences, or no counts for a repeated unique key. */
function expectModel(store: Store, report: IntegrityReport): void {
  const counts = repeats(store)
    ? { missingEntries: null, orphanEntries: null }
    : { missingEntries: missing(store), orphanEntries: orphans(store) };
  const sound = counts.missingEntries === 0 && counts.orphanEntries === 0;
  expect(report.storageError).toBe(null);
  expect(report.corruptIndexes).toEqual(
    sound
      ? []
      : [{ table: "t", index: "t_k", tableId: store.t, indexId: store.indexId, ...counts }],
  );
  expect(report.issues).toHaveLength(sound ? 0 : 1);
  expect(report.ok).toBe(sound);
}

/** A sort that never leaves memory, one in pieces, and one whose pieces are merged first. */
const SORTS = {
  "in memory": { rows: 1_500 },
  "in pieces": { rows: 1_500, bound: 2_048 },
  "in merged pieces": { rows: 2_700, group: 64, bound: 2_048 },
} satisfies Record<string, Partial<Shape>>;

describe("an index check", () => {
  it.each([{ bound: SHAPE.bound }, { bound: 4_096 }])(
    "asks for no page more often in a larger table: sort of $bound bytes",
    async ({ bound }) => {
      for (const rows of [2_000, 4_000, 8_000]) {
        const store = await setUp({ ...SHAPE, rows, bound });
        const work = await agreed(store);
        // A page is asked for by the storage pass, by a group's first, smaller chunk of rows and
        // by the rest. The parent asked for each once for every 256 entries: 33 times at 8,000.
        expect(work.most, `${String(rows)} rows`).toBeLessThanOrEqual(4);
        // The sort did it, not the comparison without one.
        expect(work.pieces > 0).toBe(bound === 4_096);
        await store.harness.close();
      }
    },
    60_000,
  );

  it("writes nothing for keys that ascend with the rows, and merges past its fan-in", async () => {
    const serial = await setUp({ ...SHAPE, ...SORTS["in pieces"], serial: true });
    const none = await watched(serial);
    expectModel(serial, none.report);
    expect([none.pieces, none.merges]).toEqual([0, 0]);
    await serial.harness.close();
    const shuffled = await setUp({ ...SHAPE, ...SORTS["in merged pieces"] });
    const some = await watched(shuffled);
    expectModel(shuffled, some.report);
    expect(some.pieces).toBeGreaterThanOrEqual(SORT_FAN_IN);
    expect(some.merges).toBe(1);
    await shuffled.harness.close();
  });

  describe.each(Object.entries(SORTS))("%s", (_, sort) => {
    it.each(Object.entries(DAMAGE))("finds %s", async (_name, damage) => {
      for (const unique of [false, true])
        for (const serial of [false, true]) {
          const store = await setUp({ ...SHAPE, ...sort, nulls: true, unique, serial });
          damage.do(store);
          expect([missing(store), orphans(store)]).toEqual([damage.missing, damage.orphans]);
          expectModel(store, await store.path.checkIntegrity());
          const refused = refuseSort(store);
          expectModel(store, await store.path.checkIntegrity());
          expect(refused).toHaveBeenCalled();
          refused.mockRestore();
          await store.harness.close();
        }
    });

    it("finds the entries deleted rows left", async () => {
      const store = await setUp({ ...SHAPE, ...sort, deletes: true, kept: 5 });
      expect([missing(store), orphans(store)]).toEqual([0, 5]);
      expectModel(store, await store.path.checkIntegrity());
      const refused = refuseSort(store);
      expectModel(store, await store.path.checkIntegrity());
      refused.mockRestore();
      await store.harness.close();
    });

    it("finds entries out of order, repeated, and of no row", async () => {
      const store = await setUp({ ...SHAPE, ...sort, keys: 40 });
      // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
      const { nextWithKeys } = StreamingRangeCursor.prototype;
      const alter: Record<string, (locators: Float64Array) => void> = {
        "out of order": (at) => {
          [at[1], at[2]] = [at[2] ?? 0, at[1] ?? 0];
        },
        repeated: (at) => {
          at[2] = at[1] ?? 0;
        },
        "of no row": (at) => {
          at[1] = 70_000 * 65_536;
        },
      };
      for (const [kind, change] of Object.entries(alter))
        for (const refuse of [false, true]) {
          let calls = 0;
          const spy = vi
            .spyOn(StreamingRangeCursor.prototype, "nextWithKeys")
            .mockImplementation(async function (this: StreamingRangeCursor, out, keys) {
              const count = await nextWithKeys.call(this, out, keys);
              // The third batch: its first entries share one key (40 keys, many rows each).
              if (this.index.def.name === "t_k" && ++calls === 3) change(out);
              return count;
            });
          const refused = refuse ? refuseSort(store) : null;
          const report = await store.path.checkIntegrity();
          expect(report.corruptIndexes, `${kind}, ${refuse ? "no sort" : "sorted"}`).toMatchObject([
            { index: "t_k", missingEntries: 1, orphanEntries: 1 },
          ]);
          spy.mockRestore();
          refused?.mockRestore();
        }
      await store.harness.close();
    });

    it("reports an index page it cannot read, with no counts", async () => {
      const store = await setUp({ ...SHAPE, ...sort });
      const view = store.path.pin({ label: "page" });
      const runs = need(view.internalTable(store.t).tableView.runs.get(store.indexId));
      const { entries } = need(runs[Math.floor(runs.length / 2)]);
      view.release();
      damageAt(store, entries.extent.offset + entries.offset + Math.floor(entries.length / 2));
      await store.harness.reopen();
      const { path } = store.harness;
      const report = await path.checkIntegrity();
      expect(report.storageOk).toBe(true);
      expect(report.corruptIndexes).toMatchObject([
        { index: "t_k", missingEntries: null, orphanEntries: null },
      ]);
      expect(report.issues).toHaveLength(1);
      expect(report.issues[0]).toContain("failed verification before completion");
      await store.harness.close();
    });
  });

  it("without the sort's memory or space at any step, finds the same", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in merged pieces"] });
    need(DAMAGE["an entry with a wrong key"]).do(store);
    need(DAMAGE["a missing entry"]).do(store);
    const { space, governor } = store.harness;
    const beginWrite = space.beginWrite.bind(space),
      admit = governor.admit.bind(governor);
    /** The `at`th write of a check's sort finds the store full. */
    const noSpace = async (at: number) => {
      let writes = 0;
      const spy = vi.spyOn(space, "beginWrite").mockImplementation((label, options) => {
        if (label.startsWith("index build") && ++writes === at)
          throw new StoreQuotaError("test: the store is full");
        return beginWrite(label, options);
      });
      expectModel(store, await store.path.checkIntegrity());
      // (The table's other index holds serial keys: its sort writes nothing.)
      expect(writes).toBe(at);
      spy.mockRestore();
    };
    /** From its `at`th request on, a sort is refused memory. */
    const noMemory = async (at: number) => {
      let refused = 0;
      const spy = vi.spyOn(governor, "admit").mockImplementation(async (options) => {
        const grant = await admit(options);
        if (options.label === SORT) {
          let asked = 0;
          const allocate = grant.allocate.bind(grant);
          grant.allocate = (bytes) => (++asked < at ? allocate(bytes) : (refused++, false));
        }
        return grant;
      });
      expectModel(store, await store.path.checkIntegrity());
      expect(refused).toBeGreaterThan(0);
      spy.mockRestore();
    };
    // The first piece, a later one, and the merge.
    for (const at of [1, 20, SORT_FAN_IN + 1]) await noSpace(at);
    for (const at of [1, 10, 100, 300]) await noMemory(at);
    await expectNothingHeld(store);
    await store.harness.close();
    expect(governor.usedBytes).toBe(0);
  }, 60_000);

  it("ends beside readers that keep their memory, and beside other checks", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in merged pieces"] });
    need(DAMAGE["an entry with a wrong key"]).do(store);
    const { governor } = store.harness;
    // The tries for the sort's memory, sooner after each other.
    const { setTimeout: real } = globalThis;
    vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) =>
      real(work, Math.min(ms ?? 0, 1))) as typeof setTimeout);
    const other = await governor.admit({ label: "test query", minimumBytes: 0, spillable: true });
    let sorts = 0,
      blocked = 0,
      refused = 0;
    watchGrants(governor, (grant) => {
      if (grant.label !== SORT) return;
      const tryGrow = grant.tryGrow.bind(grant);
      grant.tryGrow = (bytes) => {
        if (tryGrow(bytes)) return ++sorts > 0;
        refused++;
        // While the sort goes without, a query beside it still grows into what is free.
        real(() => {
          if (other.tryGrow(1_024)) other.release(1_024);
          else blocked++;
        }, 0);
        return false;
      };
    });
    const sorted: number[] = [],
      unsorted: number[] = [];
    // From room for the check alone, past room for its sort alone, to room for both.
    for (let free = 2; free <= 14; free++) {
      const kept = governor.capBytes - governor.reserveBytes - governor.usedBytes - free * 2 ** 20;
      const reader = await governor.admit({
        label: "test reader",
        minimumBytes: kept,
        spillable: false,
      });
      for (const checks of [1, 3]) {
        const reports = await Promise.all(
          Array.from({ length: checks }, () => store.path.checkIntegrity()),
        );
        for (const report of reports) expectModel(store, report);
      }
      (sorts > 0 ? sorted : unsorted).push(free);
      sorts = 0;
      reader.close();
      await expectNothingHeld(store);
    }
    const reached = `sorted with ${sorted.join()} MiB free, not with ${unsorted.join()}`;
    expect(sorted.length, reached).toBeGreaterThan(0);
    expect(unsorted.length, reached).toBeGreaterThan(0);
    expect(refused).toBeGreaterThan(0);
    expect(blocked).toBe(0);
    other.close();
    await store.harness.close();
  }, 60_000);

  it.each(["sorted", "not sorted"])(
    "refused memory by queries as it goes, never calls an index corrupt for it: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
      const { governor } = store.harness;
      const { setTimeout: real } = globalThis;
      vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) =>
        real(work, Math.min(ms ?? 0, 1))) as typeof setTimeout);
      const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
      if (how === "not sorted") refuseSort(store);
      const refused = new Set<string>();
      let reported = 0;
      for (let at = 1; at <= 14; at++) {
        const query = await governor.admit({
          label: "test query",
          minimumBytes: 0,
          spillable: true,
        });
        let calls = 0;
        const spy = vi
          .spyOn(StreamingRangeCursor.prototype, "nextWithKeys")
          .mockImplementation(function (this: StreamingRangeCursor, out, keys) {
            // At this step of an index's scan, the query takes all that is free.
            if (++calls === at)
              for (let bytes = governor.capBytes; bytes >= 1; bytes = Math.floor(bytes / 2))
                while (query.tryGrow(bytes));
            return nextWithKeys.call(this, out, keys);
          });
        const check = store.path.checkIntegrity();
        // One that may wait, holding nothing, goes on once the query ends.
        const waited = new Promise((resolve) => real(resolve, 500));
        await Promise.race([check.catch(() => undefined), waited]);
        query.close();
        try {
          expectModel(store, await check);
          reported++;
        } catch (error) {
          if (!isBudgetRefusal(error)) throw error;
          refused.add((error as Error).name);
        }
        spy.mockRestore();
        await expectNothingHeld(store);
      }
      expect(reported).toBeGreaterThan(0);
      // A refused sort's check starts again without it, holding nothing: then it can wait.
      if (how === "not sorted") expect(refused.size).toBeGreaterThan(0);
      await store.harness.close();
    },
    60_000,
  );

  it("waits for the check before it, but not once it is cancelled", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { path } = store;
    const ended: string[] = [];
    const run = (name: string, signal?: AbortSignal) =>
      path.checkIntegrity(signal === undefined ? {} : { signal }).then(
        (report) => {
          expectModel(store, report);
          ended.push(name);
        },
        (error: unknown) => {
          expect(error).toBe(signal?.reason);
          ended.push(`${name} cancelled`);
        },
      );
    const controller = new AbortController();
    const first = run("first"),
      second = run("second", controller.signal),
      third = run("third");
    controller.abort(new Error("test: enough"));
    await second;
    expect(ended).toEqual(["second cancelled"]);
    await Promise.all([first, third]);
    expect(ended).toEqual(["second cancelled", "first", "third"]);
    await expectNothingHeld(store);
    await store.harness.close();
  });

  it("fails with the error of a sort that failed: that says nothing about the index", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { space } = store.harness;
    const beginWrite = space.beginWrite.bind(space);
    const spy = vi.spyOn(space, "beginWrite").mockImplementation((label, options) => {
      if (label.startsWith(PIECE)) throw new TypeError("test: a defect");
      return beginWrite(label, options);
    });
    await expect(store.path.checkIntegrity()).rejects.toThrow("test: a defect");
    spy.mockRestore();
    expectModel(store, await store.path.checkIntegrity());
    await store.harness.close();
  });

  it("ends when its signal aborts or the path closes, at any step, and gives all back", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in merged pieces"] });
    const { governor } = store.harness;
    let reads = 0,
      sorting = 0;
    /** Runs a check that calls `stop` at its `at`th read. */
    const during = async (at: number, stop: () => void, signal?: AbortSignal) => {
      const { space } = store.harness;
      const read = space.read.bind(space);
      reads = 0;
      const spy = vi.spyOn(space, "read").mockImplementation((refs, options) => {
        if (++reads === at) {
          if (space.stats.writerBytes > 0) sorting++;
          stop();
        }
        return read(refs, options);
      });
      try {
        return await store.path.checkIntegrity(signal === undefined ? {} : { signal });
      } finally {
        spy.mockRestore();
      }
    };
    await during(Infinity, () => undefined);
    const whole = reads;
    let aborted = 0;
    for (let part = 1; part < 20; part++) {
      const controller = new AbortController();
      const reason = new Error("test: enough");
      const at = Math.floor((whole * part) / 20);
      const check = during(
        at,
        () => {
          controller.abort(reason);
        },
        controller.signal,
      );
      // (A later check finds more in the page cache, and may end with fewer reads.)
      const end = await check.then(
        () => null,
        (error: unknown) => error,
      );
      expect(end, `aborted at ${String(part)}/20`).toBe(reads < at ? null : reason);
      if (end !== null) aborted++;
      await expectNothingHeld(store);
    }
    expect(aborted).toBeGreaterThan(9);
    // Some while the sort had runs in the store.
    expect(sorting).toBeGreaterThan(1);
    expectModel(store, await store.path.checkIntegrity());
    let closed = 0;
    for (const part of [0.1, 0.2, 0.4, 0.6, 0.8]) {
      const at = Math.floor(whole * part);
      let closing: Promise<void> | null = null;
      const report = await during(at, () => {
        closing = store.harness.close();
      }).catch(() => null);
      // Never a report of what a closing store could not read.
      expect(report?.ok, `closed at ${String(part)}`).toBe(reads < at ? true : undefined);
      if (report === null) closed++;
      else closing = store.harness.close();
      await closing;
      expect(governor.usedBytes).toBe(0);
      store.grants.length = 0;
      await store.harness.open();
      Object.assign(store, { path: store.harness.path });
      expectModel(store, await store.path.checkIntegrity());
      await expectNothingHeld(store);
    }
    expect(closed).toBeGreaterThan(1);
    await store.harness.close();
  }, 60_000);

  it("yields, and sees its signal, at every step of its work in memory", async () => {
    // Nothing is read from the store: only the check's own steps can yield or stop.
    const store = await setUp({ ...SHAPE, rows: 3_000, group: 65_536, flushed: false });
    const storage = await tasks(() => store.path.checkIntegrity({ verifyIndexes: false }));
    const whole = await tasks(() => store.path.checkIntegrity());
    // For every 256 rows of each of the two indexes: about five turns in the index's cursor, and
    // more in encoding the rows' keys, taking the entries scanned, and comparing the two.
    expect(whole - storage).toBeGreaterThan(2 * 7 * Math.floor(store.rows.length / 256));
    for (let at = storage + 1; at < whole - 2; at++) {
      const controller = new AbortController();
      const reason = new Error("test: enough");
      const stop = () => {
        controller.abort(reason);
      };
      await expect(
        tasks(() => store.path.checkIntegrity({ signal: controller.signal }), { at, stop }),
        `aborted in task ${String(at)} of ${String(whole)}`,
      ).rejects.toBe(reason);
    }
    await expectNothingHeld(store);
    await store.harness.close();
  });
});

it("a check cancelled while its audit meets a write ends with its signal's reason", async () => {
  // What the audit then sees is a write half done: "allocated but unaccounted space".
  const store = await setUp({ ...SHAPE, rows: 40, group: 16 });
  const { space } = store.harness;
  const audit = await tasks(() => space.audit());
  expect(audit).toBeGreaterThan(50);
  for (let at = 1; at < Math.min(audit, 150); at++) {
    const controller = new AbortController();
    const reason = new Error("test: enough");
    const writer = space.beginWrite("test");
    const stop = () => {
      if (controller.signal.aborted) return;
      writer.open(4_096);
      controller.abort(reason);
    };
    await expect(
      tasks(() => store.path.checkIntegrity({ signal: controller.signal }), { at, stop }),
      `cancelled in task ${String(at)} of ${String(audit)}`,
    ).rejects.toBe(reason);
    await writer.abort();
  }
  await expectNothingHeld(store);
  await store.harness.close();
});

describe("damage to generated indexes", () => {
  const reach = createReach("index check", INDEX_CHECK_REACH);
  const shape: fc.Arbitrary<Shape> = fc
    .record({
      rows: fc.integer({ min: 0, max: 2_600 }),
      group: fc.constantFrom(64, 512),
      keys: fc.constantFrom(null, 2, 50, 1_000),
      nulls: fc.boolean(),
      composite: fc.boolean(),
      unique: fc.boolean(),
      serial: fc.boolean(),
      bound: fc.constantFrom(1_024, 8_192, SHAPE.bound),
      deletes: fc.boolean(),
      kept: fc.constantFrom(0, 0, 3),
      flushed: fc.boolean(),
      seed: fc.integer({ min: 0, max: 0xffff_ffff }),
    })
    .map((each) => ({ ...each, keys: each.unique ? null : each.keys }));

  it.each(seedsFor("next-index-check", [0x1dc01, 0x1dc02, 0x1dc03]))(
    "is counted as the model counts it, a page read a fixed number of times: seed %i",
    async (seed) => {
      await fc.assert(
        fc.asyncProperty(
          shape,
          fc.array(fc.constantFrom(...Object.keys(DAMAGE)), { maxLength: 6 }),
          async (made, damages) => {
            reach.beginHistory();
            const store = await setUp(made);
            try {
              for (const damage of damages) need(DAMAGE[damage]).do(store);
              const work = await agreed(store);
              if (made.flushed) expect(work.most).toBeLessThanOrEqual(4);

              if (missing(store) + orphans(store) === 0) reach.reach("a sound index");
              if (missing(store) > 0) reach.reach("missing entries");
              if (orphans(store) > 0) reach.reach("orphan entries");
              if (store.kept.length > 0) reach.reach("entries of deleted rows");
              if (store.rows.length > 1_000 && made.flushed)
                reach.reach("over 1,000 rows in flushed groups");
              if (!made.flushed) reach.reach("rows in memtables");
              if (made.serial && made.bound < 9_000 && work.pieces === 0 && made.rows > 300)
                reach.reach("in order, nothing written");
              if (work.pieces > 0) reach.reach("sorted in pieces");
              if (work.merges > 0) reach.reach("pieces merged");
              if (work.pieces > 0 && orphans(store) > 0 && missing(store) > 0)
                reach.reach("damage of both kinds, sorted in pieces");
            } finally {
              await store.harness.close();
            }
            expect(store.harness.governor.usedBytes).toBe(0);
          },
        ),
        { seed, numRuns: 20 },
      );
    },
    120_000,
  );

  it("reached every declared state", () => {
    reach.assertReached();
  });
});
