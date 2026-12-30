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
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { createReach, INDEX_CHECK_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { WritePathClosedError, type IntegrityReport } from "../access/write-path.js";
import { encodeEqualityKey } from "../keys/key-encoding.js";
import type { Grant } from "../memory/governor.js";
import { StoreQuotaError } from "../storage-errors.js";
import type { StoreSession } from "../storage/contract.js";
import type { BlobRef } from "../storage/extents.js";
import { taskClock } from "../task.js";
import { need } from "./bytes.js";
import { WritePathImpl } from "./engine.js";
import { ROOM_ANSWER_MS, ROOM_RETRY_MS, SORT_FAN_IN } from "./index-check.js";
import { KeyDelta } from "./key-hash.js";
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
import { SnapshotImpl } from "./view.js";

/** The repeating timers that write/index-check.ts starts: how many in a test, and those that run.
 * Not the governor's one watch, which a waiting check may start and which ends itself. */
const timers = { started: 0, running: new Set<unknown>() };
const { setInterval: startTimer, clearInterval: stopTimer } = globalThis;

beforeEach(() => {
  timers.started = 0;
  timers.running.clear();
  vi.spyOn(globalThis, "setInterval").mockImplementation(((work: () => void, ms?: number) => {
    const timer = startTimer(work, ms);
    const stack = new Error().stack ?? "";
    if (stack.includes("index-check.ts:") && !stack.includes("governor.ts:")) {
      timers.started++;
      timers.running.add(timer);
    }
    return timer;
  }) as typeof setInterval);
  vi.spyOn(globalThis, "clearInterval").mockImplementation((timer) => {
    timers.running.delete(timer);
    stopTimer(timer);
  });
});

afterEach(() => {
  vi.restoreAllMocks();
});

const encoder = new TextEncoder();
const SORT = "checkIntegrity sort",
  SCAN = "checkIntegrity index scan",
  PIECE = "index build piece",
  MERGE = "index build merge";

interface Shape {
  readonly rows: number;
  /** Rows a memtable, and so a flushed group, holds. */
  readonly group: number;
  /** Distinct keys, about; every row its own when null. */
  readonly keys: number | null;
  /** Some rows have a null key, in either column of a composite one. */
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
  /** Bytes each key is longer. */
  readonly pad?: number;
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
const keyBytes = (k: string | null, n?: number | null) =>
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
  /** The extent space's memory, which a storage audit works with. */
  let spaceGrant: Grant | null = null;
  watchGrants(harness.governor, (grant) => {
    if (grant.label === "startup") spaceGrant = grant;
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
    return `${String(Math.floor(random() * 1e9))}-${String(id)}`.padEnd(shape.pad ?? 0, "x");
  };
  const insert = (from: number, to: number) => {
    const ids = Array.from({ length: to - from }, (_, k) => from + k);
    const second = ids.map((id) => (shape.nulls && id % 11 === 0 ? null : id % 7));
    return autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), texts(ids.map(keyOf)), ints(second)), null),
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
        laterNull: shape.composite && values[1] !== null && values[2] === null,
        key: keyBytes(
          values[1] as string | null,
          shape.composite ? (values[2] as number | null) : undefined,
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
    spaceGrant: need<Grant>(spaceGrant),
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

const isSort = (grant: Grant) => grant.label === SORT;

/** Hands each grant of the check that `which` picks to `change` before the check has it. */
function changeGrants(
  { harness }: Store,
  which: (grant: Grant) => boolean,
  change: (grant: Grant) => void,
) {
  const { governor } = harness;
  const before = {
    admit: governor.admit.bind(governor),
    admitGroup: governor.admitGroup.bind(governor),
  };
  const changes = {
    count: 0,
    mockRestore: () => {
      Object.assign(governor, before);
    },
  };
  watchGrants(governor, (grant) => {
    if (!which(grant)) return;
    changes.count++;
    change(grant);
  });
  return changes;
}
/** Refuses the check's sort all memory, from its first use of what it was granted. */
const refuseSort = (store: Store) =>
  changeGrants(store, isSort, (grant) => {
    grant.allocate = () => false;
  });

/** Timers of a check that waits for memory end after `ms`, and are counted. */
function shortenWaits(ms = 1) {
  const { setTimeout: real } = globalThis;
  const waits = { count: 0 };
  vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, wanted?: number) => {
    if (wanted === ROOM_RETRY_MS) waits.count++;
    return real(work, Math.min(wanted ?? 0, ms));
  }) as typeof setTimeout);
  return { real, waits };
}
/** Takes all that is free, for `grant`. */
function takeAll(grant: Grant, bytes: number): void {
  for (let step = bytes; step >= 1; step = Math.floor(step / 2)) while (grant.tryGrow(step));
}
/** Calls `then` at the `at`th step of the scans of indexes from here on. */
function atScanStep(at: number, then: () => void) {
  const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
  let calls = 0;
  return vi.spyOn(StreamingRangeCursor.prototype, "nextWithKeys").mockImplementation(function (
    this: StreamingRangeCursor,
    out,
    keys,
  ) {
    if (++calls === at) then();
    return nextWithKeys.call(this, out, keys);
  });
}

/** Runs the check, counting what it asks the extent space for and which runs it writes. */
async function watched(store: Store, sortRefused = false) {
  const { harness, path } = store;
  const { governor, space } = harness;
  const refused = sortRefused ? refuseSort(store) : null;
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
    admitGroup = governor.admitGroup.bind(governor);
  const spies = [
    // From here on it reads tables and indexes; before, the space audits itself.
    vi.spyOn(governor, "admitGroup").mockImplementation((options) => {
      counting ||= options.label === "checkIntegrity";
      return admitGroup(options);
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
    refused?.mockRestore();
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
  expect(timers.running.size, "timers that still run").toBe(0);
  for (const grant of grants.splice(0))
    expect([grant.label, grant.allocated, grant.held]).toEqual([grant.label, 0, 0]);
  await harness.path.quiesce();
  await harness.space.audit();
  // A flush may have begun since: its writer has extents too, until it has published them.
  await harness.path.quiesce();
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
          expect(refused.count).toBeGreaterThan(0);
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
        "past its segment's rows": (at) => {
          at[1] = Math.floor((at[1] ?? 0) / 65_536) * 65_536 + 65_535;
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
    const beginWrite = space.beginWrite.bind(space);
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
      const spy = changeGrants(store, isSort, (grant) => {
        let asked = 0;
        const allocate = grant.allocate.bind(grant);
        grant.allocate = (bytes) => (++asked < at ? allocate(bytes) : (refused++, false));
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
    const { real, waits } = shortenWaits();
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
    // A sort that has not begun is worth no wait: the check goes on without it at once.
    expect(waits.count).toBe(0);
    other.close();
    await store.harness.close();
  }, 60_000);

  it("begins no sort without room for the rows it reads beside it", async () => {
    // Chunks of rows about as large as a chunk may be.
    const store = await setUp({ ...SHAPE, group: 4_096, pad: 200, bound: 2 ** 16 });
    const { governor } = store.harness;
    const { waits } = shortenWaits();
    let sorts = 0,
      refused = 0;
    changeGrants(store, isSort, (grant) => {
      const tryGrow = grant.tryGrow.bind(grant);
      grant.tryGrow = (bytes) => {
        const grown = tryGrow(bytes);
        if (grown) sorts++;
        else refused++;
        return grown;
      };
    });
    for (let free = 5; free <= 12; free += 0.25) {
      const kept = governor.capBytes - governor.reserveBytes - governor.usedBytes - free * 2 ** 20;
      const reader = await governor.admit({
        label: "test reader",
        minimumBytes: kept,
        spillable: false,
      });
      expectModel(store, await store.path.checkIntegrity());
      expect(waits.count, `${String(free)} MiB free`).toBe(0);
      reader.close();
    }
    expect(sorts).toBeGreaterThan(0);
    expect(refused).toBeGreaterThan(0);
    await expectNothingHeld(store);
    await store.harness.close();
  }, 60_000);

  it.each(["sorted", "not sorted"])(
    "refused memory by queries as it goes, never calls an index corrupt for it: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
      const { governor } = store.harness;
      const { real } = shortenWaits();
      if (how === "not sorted") refuseSort(store);
      const refused = new Set<string>();
      let reported = 0;
      for (let at = 1; at <= 14; at++) {
        const query = await governor.admit({
          label: "test query",
          minimumBytes: 0,
          spillable: true,
        });
        const spy = atScanStep(at, () => {
          takeAll(query, governor.capBytes);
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
          expect(error).toMatchObject({ sqlState: "53200" });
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

  it.each(["sorted", "not sorted"])(
    "never waits holding memory that growth queued before it needs: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
      const { governor } = store.harness;
      const { real } = shortenWaits();
      const admitGroup = governor.admitGroup.bind(governor);
      const chain = governor.openHolderChain("test owner", "owner");
      let reported = 0;
      // Just after the scan's memory is granted (0), then at steps of the scan.
      for (const at of [0, 1, 2, 4, 6, 8, 12])
        for (const over of [0.5, 1, 2]) {
          const asked: Array<Promise<Grant>> = [];
          const { capBytes, reserveBytes } = governor;
          const grow = () => {
            if (asked.length > 0) return;
            const free = () => capBytes - reserveBytes - governor.usedBytes;
            const ask = async (label: string, minimumBytes: number, holder: object) => {
              const grants = [{ label, minimumBytes, spillable: false }];
              return need((await admitGroup({ label, grants, ...holder }))[0]);
            };
            asked.push(ask("test reader", free() - 4 * 2 ** 20, {}));
            // More than is free, and less than is once the check gives back what it holds.
            const growth = ask("test growth", (4 + over) * 2 ** 20, {
              holdsCredit: chain,
              nameless: true,
            });
            asked.push(growth);
            // Once it has the memory it soon ends: the check may wait for that.
            void growth.then((grant) => {
              grant.close();
            });
          };
          const granted = changeGrants(
            store,
            () => true,
            (grant) => {
              if (how === "not sorted" && isSort(grant)) grant.allocate = () => false;
              if (at === 0 && grant.label === SCAN) grow();
            },
          );
          const steps = at === 0 ? null : atScanStep(at, grow);
          const check = store.path.checkIntegrity().then(
            (report) => {
              expectModel(store, report);
              reported++;
            },
            (error: unknown) => {
              expect(error).toMatchObject({ sqlState: "53200" });
            },
          );
          const late = new Promise((resolve) => real(() => resolve("both wait for good"), 10_000));
          const both = check.then(() => Promise.all(asked)).then(() => "both ended");
          expect(await Promise.race([both, late]), `at ${String(at)}`).toBe("both ended");
          granted.mockRestore();
          steps?.mockRestore();
          expect(asked, `at ${String(at)}`).toHaveLength(2);
          for (const grant of await Promise.all(asked)) grant.close();
          await expectNothingHeld(store);
        }
      expect(reported).toBeGreaterThan(0);
      await store.harness.close();
    },
    60_000,
  );

  it.each(["sorted", "sorting", "not sorted"])(
    "gives way to a write that waits for the memory it holds: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, rows: 60_000, group: 8_192 });
      const { governor } = store.harness;
      if (how === "not sorted") refuseSort(store);
      let steps = 0,
        asks = 0,
        waited = false,
        ended = 0;
      const query = await governor.admit({ label: "test query", minimumBytes: 0, spillable: true });
      const admitGroup = governor.admitGroup.bind(governor);
      governor.admitGroup = (options) => {
        if (!options.label.startsWith("complete grow") || steps < 3) return admitGroup(options);
        const wanted = options.grants.reduce((sum, { minimumBytes }) => sum + minimumBytes, 0);
        // The first is 1 MB more than is free, which the check holds; the rest fit.
        const first = asks++ === 0;
        if (first) while (free() >= wanted - 2 ** 20 && query.tryGrow(4_096));
        else query.close();
        const granted = admitGroup(options);
        if (first) waited = governor.queueLengths.holders === 1;
        return granted;
      };
      const free = () => governor.capBytes - governor.reserveBytes - governor.usedBytes;
      const commits: Array<Promise<unknown>> = [];
      /** One step of a check of a large index on a slow disk: 50 ms, until the write has ended. */
      const step = async () => {
        if (++steps === 3) {
          // More than is free, so the write path gives back what it keeps for its next commit.
          const minimumBytes = free() + 2 ** 21;
          (await governor.admit({ label: "test reader", minimumBytes, spillable: false })).close();
          const commit = autocommit(store.path, (s) =>
            s.table(store.t).insert(batch(ints([900_000]), texts(["late"]), ints([1])), null),
          );
          commits.push(commit.then(() => (ended = steps)));
        }
        if (ended === 0) await new Promise((resolve) => setTimeout(resolve, 50));
      };
      const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
      vi.spyOn(StreamingRangeCursor.prototype, "nextWithKeys").mockImplementation(async function (
        this: StreamingRangeCursor,
        out,
        keys,
      ) {
        await step();
        return nextWithKeys.call(this, out, keys);
      });
      const order = Reflect.get(KeyDelta.prototype, "buildBulkOrderInSlices");
      if (how === "sorting")
        vi.spyOn(KeyDelta.prototype, "buildBulkOrderInSlices").mockImplementation(async function (
          this: KeyDelta,
          stopped,
        ) {
          while (steps < 233 && ended === 0) {
            await step();
            stopped();
          }
          await order.call(this, stopped);
        });
      const end = await store.path.checkIntegrity().then(
        (report) => ({ report }),
        (error: unknown) => ({ error }),
      );
      expect(waited, "the write waited").toBe(true);
      await Promise.all(commits);
      expect(timers.started).toBeGreaterThan(0);
      // "About a second" (docs, Storage, "Checking integrity"), at 50 ms a step, with time to spare.
      expect(ended - 3).toBeLessThan(2_500 / 50);
      if ("report" in end) expectModel(store, end.report);
      else expect(end.error).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
      // Without the sort it needs little, and may go on beside the write that has its memory.
      if (how === "not sorted") expect(end).toHaveProperty("error");
      query.close();
      await expectNothingHeld(store);
      expectModel(store, await store.path.checkIntegrity());
      await store.harness.close();
    },
    60_000,
  );

  it("queues nothing while it sorts, and stops at once when cancelled as it waits", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { governor } = store.harness;
    const { real, waits } = shortenWaits();
    let taken = 0;
    for (let at = 1; at <= 12; at++) {
      const query = await governor.admit({ label: "test query", minimumBytes: 0, spillable: true });
      // It gives memory back when asked, but only after a while, and none this time.
      query.onReclaimRequest(() => new Promise((resolve) => real(resolve, 5)));
      const controller = new AbortController();
      const reason = new Error("test: enough");
      let queued = 0,
        since = -1,
        running = true;
      const watch = () => {
        queued = Math.max(queued, governor.queueLengths.reads, governor.queueLengths.admissions);
        // Its first wait for memory: from there on it may make no more than the one under way.
        if (since < 0 && waits.count > 0) {
          since = waits.count;
          controller.abort(reason);
        }
        if (running) setImmediate(watch);
      };
      waits.count = 0;
      const spy = atScanStep(at, () => {
        takeAll(query, governor.capBytes);
        setImmediate(watch);
      });
      const end = await store.path.checkIntegrity({ signal: controller.signal }).then(
        () => null,
        (error: unknown) => error,
      );
      running = false;
      if (since >= 0) {
        taken++;
        expect(end).toBe(reason);
        expect(waits.count - since, `at ${String(at)}`).toBeLessThanOrEqual(1);
        expect(queued, `at ${String(at)}`).toBe(0);
      }
      query.close();
      spy.mockRestore();
      await expectNothingHeld(store);
    }
    expect(taken).toBeGreaterThan(0);
    await store.harness.close();
  }, 60_000);

  it("begins no other sort once one was refused under way", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    let begun = 0;
    const spy = changeGrants(store, isSort, (grant) => {
      const tryGrow = grant.tryGrow.bind(grant);
      grant.tryGrow = (bytes) => tryGrow(bytes) && ++begun > 0;
      grant.allocate = () => false;
    });
    const report = await store.path.checkIntegrity();
    expect(report.checkedIndexes).toBe(2);
    expect(begun).toBe(1);
    spy.mockRestore();
    // Refused by a query that keeps the memory, it waits a little, and once for all indexes.
    const { governor } = store.harness;
    const { waits } = shortenWaits();
    const query = await governor.admit({ label: "test query", minimumBytes: 0, spillable: true });
    let most = 0;
    for (let at = 1; at <= 12; at++) {
      waits.count = 0;
      const step = atScanStep(at, () => {
        takeAll(query, governor.capBytes);
      });
      expectModel(store, await store.path.checkIntegrity());
      most = Math.max(most, waits.count);
      step.mockRestore();
      query.release(query.held);
    }
    // About 0.1 s: the check can go on without the sort.
    expect(most * ROOM_RETRY_MS).toBe(100);
    query.close();
    // The next check may sort again.
    expect((await watched(store)).pieces).toBeGreaterThan(0);
    await store.harness.close();
  });

  it("holds a bounded part of wide keys, and gives back what a segment took", async () => {
    // 1 KB keys: a chunk of 4,096 rows, the most by their number, would hold over 4 MB of them.
    const store = await setUp({ ...SHAPE, rows: 12_288, group: 4_096, pad: 1_000, bound: 2 ** 20 });
    let peak = 0,
      unused = -1,
      grant: Grant | null = null;
    changeGrants(
      store,
      (granted) => granted.label === "checkIntegrity rows",
      (granted) => {
        grant = granted;
        const allocate = granted.allocate.bind(granted);
        granted.allocate = (bytes) => {
          const done = allocate(bytes);
          peak = Math.max(peak, granted.allocated);
          return done;
        };
      },
    );
    const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
    vi.spyOn(StreamingRangeCursor.prototype, "nextWithKeys").mockImplementation(function (
      this: StreamingRangeCursor,
      out,
      keys,
    ) {
      // The last step of an index's scan comes after all rows are read.
      const { held, allocated } = need<Grant>(grant);
      unused = held - allocated;
      return nextWithKeys.call(this, out, keys);
    });
    expectModel(store, await store.path.checkIntegrity());
    expect(unused).toBe(0);
    // The keys of a chunk, once in their pages and once as vectors, and the check's own buffers.
    expect(peak).toBeLessThan(4 * 2 ** 20);
    await store.harness.close();
  });

  it("keeps the root of one segment at a time, however many there are", async () => {
    const store = await setUp({ ...SHAPE, group: 64 });
    const hold = Reflect.get(SnapshotImpl.prototype, "hold"),
      unhold = Reflect.get(SnapshotImpl.prototype, "unhold");
    const held = new Set<object>();
    let most = 0,
      roots = 0;
    vi.spyOn(SnapshotImpl.prototype, "hold").mockImplementation(function (
      this: SnapshotImpl,
      root,
      key,
    ) {
      const kept = hold.call(this, root, key);
      if (kept && key !== undefined) {
        held.add(root);
        roots++;
        most = Math.max(most, held.size);
      }
      return kept;
    });
    vi.spyOn(SnapshotImpl.prototype, "unhold").mockImplementation(function (
      this: SnapshotImpl,
      root,
      key,
    ) {
      held.delete(root);
      unhold.call(this, root, key);
    });
    expectModel(store, await store.path.checkIntegrity());
    expect(most).toBe(1);
    // Each segment's, once for each of the two indexes.
    expect(roots).toBeGreaterThan(100);
    await store.harness.close();
  });

  it("leaves a store that is nearly full its room for other writes", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { harness } = store;
    const { backend } = harness;
    const open = backend.open.bind(backend);
    const headroom = 64 * 2 ** 20;
    /** What the store says it has room for: when it is first asked, and later. */
    let says: readonly [number | null, number | null] = [null, null];
    let limit = Infinity,
      asks = 0,
      refused = 0,
      session: StoreSession | null = null;
    vi.spyOn(backend, "open").mockImplementation(async (lease) => {
      const opened = (session = await open(lease));
      opened.estimateRoom = () => Promise.resolve(says[asks++ === 0 ? 0 : 1]);
      const writeData = opened.writeData.bind(opened);
      opened.writeData = (offset, bytes, options) => {
        if (offset + bytes.length <= limit) return writeData(offset, bytes, options);
        refused++;
        return Promise.reject(new StoreQuotaError("test: the store is full"));
      };
      return opened;
    });
    Object.assign(store, { path: await harness.reopen() });
    const pieces = async (before: number | null, after = before) => {
      says = [before, after];
      asks = 0;
      const work = await watched(store);
      expectModel(store, work.report);
      return work.pieces;
    };
    // A store that does not say, or has room for the sort and the headroom.
    const all = await pieces(null);
    expect(all).toBeGreaterThan(3);
    expect(await pieces(headroom + 2 ** 20)).toBe(all);
    // Room for one of them alone, though each piece is far smaller than the headroom.
    expect(await pieces(headroom)).toBe(0);
    expect(await pieces(2 ** 20)).toBe(0);
    // Room for the first piece, and then no more: others took it.
    expect(await pieces(headroom + 2 ** 20, 0)).toBe(1);
    // What is free inside a file is the store's already, but not inside a store that gives it back.
    const { space } = harness;
    const stats = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(space), "stats");
    const spy = vi.spyOn(space, "stats", "get").mockImplementation(() => ({
      ...(stats?.get?.call(space) as typeof space.stats),
      freeBytes: 2 * headroom,
    }));
    expect(await pieces(0)).toBe(all);
    Object.assign(need<StoreSession>(session), { reclaimsInterior: true });
    expect(await pieces(0)).toBe(0);
    spy.mockRestore();
    // The last of the store is for the writes beside the check: none finds it full.
    says = [0, 0];
    limit = space.stats.dataBytes + 256 * 1024;
    const { path } = store;
    const checks = (async () => {
      for (let k = 0; k < 4; k++) expect((await path.checkIntegrity()).storageOk).toBe(true);
    })();
    for (let id = 5_000; id < 5_040; id++)
      await autocommit(path, (s) =>
        s.table(store.t).insert(batch(ints([id]), texts([`late ${String(id)}`]), ints([1])), null),
      );
    await checks;
    expect(refused).toBe(0);
    await harness.close();
  });

  it.each(["once", "from then on"])(
    "refused memory at each of its requests in turn, reports what is so or is out of memory: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, rows: 300, group: 64, bound: 2_048 });
      need(DAMAGE["an entry with a wrong key"]).do(store);
      const { governor } = store.harness;
      shortenWaits();
      let asked = 0,
        at = Infinity,
        by = "",
        checking = false;
      /** Counts a request, and says whether it is refused: the `at`th, or any later one too. */
      const refuse = (step: string, label: string, inHand = false) => {
        if (!checking || inHand) return false;
        asked++;
        const refused = how === "once" ? asked === at : asked >= at;
        if (refused) by = `${step} of ${label}`;
        return refused;
      };
      const from = (grant: Grant) => {
        const allocate = grant.allocate.bind(grant),
          tryGrow = grant.tryGrow.bind(grant);
        // (What a grant of the check holds is its own: no other work can take it back.)
        const inHand = (bytes: number) =>
          grant !== store.spaceGrant && bytes <= grant.held - grant.allocated - grant.loaned;
        grant.allocate = (bytes) =>
          !refuse("allocate", grant.label, inHand(bytes)) && allocate(bytes);
        grant.tryGrow = (bytes) => !refuse("tryGrow", grant.label) && tryGrow(bytes);
        const makeRoom = grant.makeRoom?.bind(grant),
          reclaimRoom = grant.reclaimRoom?.bind(grant);
        if (makeRoom !== undefined)
          grant.makeRoom = (...args) =>
            refuse("makeRoom", grant.label) ? Promise.resolve(false) : makeRoom(...args);
        if (reclaimRoom !== undefined)
          grant.reclaimRoom = (...args) =>
            refuse("reclaimRoom", grant.label) ? Promise.resolve(false) : reclaimRoom(...args);
      };
      from(store.spaceGrant);
      watchGrants(governor, (grant) => {
        if (grant.label.startsWith("checkIntegrity")) from(grant);
      });
      const run = async () => {
        asked = 0;
        checking = true;
        try {
          return await store.path.checkIntegrity();
        } finally {
          checking = false;
        }
      };
      expectModel(store, await run());
      const whole = asked;
      const ends = { reported: 0, refused: 0 };
      const unmended = new Set<string>();
      for (at = 1; at <= whole; at++)
        try {
          expectModel(store, await run());
          ends.reported++;
        } catch (error) {
          expect(error, `request ${String(at)}`).toMatchObject({ sqlState: "53200" });
          ends.refused++;
          // One refusal of a step of its own is made good; the storage audit's is not.
          if (how === "once") unmended.add(by);
        }
      if (how === "once") expect(ends.reported).toBeGreaterThan(0);
      expect(ends.refused).toBeGreaterThan(0);
      expect([...unmended].filter((step) => !step.endsWith("startup"))).toEqual([]);
      at = Infinity;
      expectModel(store, await run());
      await expectNothingHeld(store);
      await store.harness.close();
    },
    60_000,
  );

  it.each(["sorted", "not sorted"])(
    "names what it holds as it waits, so that no growth waits for it in turn: %s",
    async (how) => {
      const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
      const { governor } = store.harness;
      const { real } = shortenWaits();
      const admitGroup = governor.admitGroup.bind(governor);
      const chain = governor.openHolderChain("test owner", "owner");
      /** Of the check's requests for a scan's memory, the one that finds the growth queued. */
      const last = how === "sorted" ? 1 : 2;
      let scans = 0,
        refused = 0;
      if (how === "not sorted") refuseSort(store);
      let growth: Promise<unknown> = Promise.resolve();
      const inner = governor.admitGroup.bind(governor);
      governor.admitGroup = async (options) => {
        if (options.label !== SCAN || ++scans !== last) return await inner(options);
        // Whatever others would give back is taken first, then given up: it is free now. The
        // first time, that has rows in memory written out: once they are, nothing else runs.
        for (let round = 0; round < 2; round++) {
          const taker = await governor.admit({
            label: "test taker",
            minimumBytes: 0,
            spillable: true,
          });
          for (let step = governor.capBytes; step >= 1; step = Math.floor(step / 2))
            while ((await taker.reclaimRoom?.(step)) === true) taker.allocate(step);
          taker.close();
          await store.path.quiesce();
        }
        // A statement holds all of it but 64 KB, and its growth needs that and half of what the
        // check keeps. Growth is served before any other request: the check's waits behind it.
        const kept = need(store.grants.find((grant) => grant.allocated > 0)).allocated;
        const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
        const held = await governor.admit({
          label: "test statement",
          minimumBytes: free - 65_536,
          spillable: false,
        });
        growth = admitGroup({
          label: "test growth",
          grants: [{ label: "test growth", minimumBytes: 65_536 + kept / 2, spillable: false }],
          holdsCredit: chain,
          holdings: () => ({ grants: [held] }),
        })
          .then(
            (grants) => {
              for (const grant of grants) grant.close();
            },
            (error: unknown) => {
              expect(error).toMatchObject({ sqlState: "53200" });
              refused++;
            },
          )
          .finally(() => {
            held.close();
          });
        expect(governor.queueLengths.holders).toBe(1);
        return await inner(options);
      };
      const check = store.path.checkIntegrity().then(
        (report) => {
          expectModel(store, report);
        },
        (error: unknown) => {
          expect(error).toMatchObject({ sqlState: "53200" });
          refused++;
        },
      );
      const late = new Promise((resolve) => real(() => resolve("both wait for good"), 10_000));
      const both = check.then(() => growth).then(() => "both ended");
      expect(await Promise.race([both, late])).toBe("both ended");
      expect(scans).toBeGreaterThanOrEqual(last);
      expect(refused).toBe(1);
      governor.admitGroup = admitGroup;
      chain.close();
      await expectNothingHeld(store);
      await store.harness.close();
    },
  );

  describe("asks the store for its room, and", () => {
    /** The store's `estimateRoom` from the next open on is `answer`. */
    const opened = async (answer: () => Promise<number | null>) => {
      const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
      const { backend } = store.harness;
      const open = backend.open.bind(backend);
      const asked = { count: 0 };
      vi.spyOn(backend, "open").mockImplementation(async (lease) => {
        const session = await open(lease);
        session.estimateRoom = () => {
          asked.count++;
          return answer();
        };
        return session;
      });
      Object.assign(store, { path: await store.harness.reopen() });
      return { store, asked };
    };
    const never = () => new Promise<never>(() => undefined);

    it.each<[string, () => Promise<number | null>]>([
      ["null", () => Promise.resolve(null)],
      ["undefined", () => Promise.resolve(undefined as never)],
      ["NaN", () => Promise.resolve(Number.NaN)],
      ["text", () => Promise.resolve("much" as never)],
      ["a rejection", () => Promise.reject(new Error("test: blocked by a policy"))],
      [
        "an exception",
        () => {
          throw new TypeError("test: no estimate");
        },
      ],
    ])("sorts when the answer is %s: that says nothing of the index", async (_, answer) => {
      const { store, asked } = await opened(answer);
      const work = await watched(store);
      expectModel(store, work.report);
      expect(work.report.ok).toBe(true);
      expect(work.pieces).toBeGreaterThan(3);
      expect(asked.count).toBe(work.pieces);
      await expectNothingHeld(store);
      await store.harness.close();
    });

    it("waits a second for an answer that never comes, and only once", async () => {
      const { store, asked } = await opened(never);
      const { setTimeout: real } = globalThis;
      const waits: number[] = [];
      vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) => {
        if (ms === ROOM_ANSWER_MS) waits.push(ms);
        return real(work, Math.min(ms ?? 0, 1));
      }) as typeof setTimeout);
      const work = await watched(store);
      expectModel(store, work.report);
      expect(work.pieces).toBeGreaterThan(3);
      expect([asked.count, waits]).toEqual([1, [1_000]]);
      await store.harness.close();
    });

    it.each(["its signal", "a close"])("ends at once by %s as it waits", async (how) => {
      const { store, asked } = await opened(never);
      const { path } = store;
      const { setTimeout: real } = globalThis;
      // The second it may wait never passes here: only what stops the check can end it.
      vi.spyOn(globalThis, "setTimeout").mockImplementation(((work: () => void, ms?: number) =>
        ms === ROOM_ANSWER_MS ? 0 : real(work, ms)) as typeof setTimeout);
      const controller = new AbortController();
      const reason = new Error("test: enough");
      const check = path.checkIntegrity({ signal: controller.signal });
      const ended = check.then(
        () => null,
        (error: unknown) => error,
      );
      while (asked.count === 0) await new Promise((resolve) => real(resolve, 1));
      if (how === "its signal") controller.abort(reason);
      const closing = how === "a close" ? store.harness.close() : null;
      const late = new Promise((resolve) => real(() => resolve("it waits for good"), 10_000));
      const error = await Promise.race([ended, late]);
      if (closing === null) {
        expect(error).toBe(reason);
        await expectNothingHeld(store);
      } else expect(error).toBeInstanceOf(WritePathClosedError);
      expect(await Promise.race([closing ?? store.harness.close(), late])).toBe(undefined);
      expect(store.harness.governor.usedBytes).toBe(0);
    });
  });

  it("fails with an error that is no proof of damage, wherever it meets one", async () => {
    // A read the platform fails, a defect, a path that failed: none says what is stored.
    const errors = [
      new DOMException("test: the file could not be read", "NotReadableError"),
      new TypeError("test: a defect"),
      new RangeError("test: another defect"),
    ];
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { space } = store.harness;
    const { path } = store;
    const at: Record<string, (error: Error) => { mockRestore(): void }> = {
      "the storage audit": (error) => vi.spyOn(space, "audit").mockRejectedValue(error),
      "the index's scan": (error) =>
        atScanStep(2, () => {
          throw error;
        }),
    };
    for (const sort of [true, false]) {
      const refused = sort ? null : refuseSort(store);
      for (const [where, fail] of Object.entries(at))
        for (const error of errors) {
          const spy = fail(error);
          const end = await path.checkIntegrity().catch((thrown: unknown) => thrown);
          expect(end, `${where}, ${error.name}`).toBe(error);
          spy.mockRestore();
        }
      refused?.mockRestore();
    }
    expectModel(store, await path.checkIntegrity());
    await expectNothingHeld(store);
    await store.harness.close();
  });

  it("fails with the error of a table's page that cannot be read", async () => {
    const store = await setUp({ ...SHAPE });
    const { backend } = store.harness;
    const open = backend.open.bind(backend);
    const error = new DOMException("test: the file could not be read", "NotReadableError");
    let failing = false;
    vi.spyOn(backend, "open").mockImplementation(async (lease) => {
      const session = await open(lease);
      const readDataInto = session.readDataInto.bind(session);
      session.readDataInto = (...args) => (failing ? Promise.reject(error) : readDataInto(...args));
      return session;
    });
    const path = await store.harness.reopen();
    const audit = store.harness.space.audit.bind(store.harness.space);
    const spy = vi.spyOn(store.harness.space, "audit").mockImplementation(async (signal) => {
      await audit(signal);
      failing = true;
    });
    await expect(path.checkIntegrity()).rejects.toBe(error);
    spy.mockRestore();
    failing = false;
    expect((await path.checkIntegrity()).ok).toBe(true);
    await store.harness.close();
  });

  it("closes each scan before it opens another, and before it ends", async () => {
    // A sort that is refused leaves its scan to nobody: open, it keeps the pages it reads.
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { path } = store;
    const opened = new Set<StreamingRangeCursor>(),
      open = new Set<StreamingRangeCursor>();
    const capacity = need(
      Object.getOwnPropertyDescriptor(StreamingRangeCursor.prototype, "keyCapacity"),
    );
    const close = need(Object.getOwnPropertyDescriptor(StreamingRangeCursor.prototype, "close"));
    let most = 0;
    // Each scan asks for it as it opens.
    vi.spyOn(StreamingRangeCursor.prototype, "keyCapacity", "get").mockImplementation(function (
      this: StreamingRangeCursor,
    ) {
      if (!opened.has(this)) open.add(this);
      opened.add(this);
      most = Math.max(most, open.size);
      return Number(capacity.get?.call(this));
    });
    vi.spyOn(StreamingRangeCursor.prototype, "close").mockImplementation(function (
      this: StreamingRangeCursor,
    ) {
      open.delete(this);
      Reflect.apply(close.value as () => void, this, []);
    });
    /** Scans opened since the last call: none of them is open now. */
    let before = 0;
    const scans = () => {
      const since = opened.size - before;
      before = opened.size;
      expect([most, open.size]).toEqual([1, 0]);
      return since;
    };
    expect((await path.checkIntegrity()).ok).toBe(true);
    const sorted = scans();
    expect(sorted).toBeGreaterThan(0);
    const reason = new Error("test: enough");
    const spy = atScanStep(2, () => {
      throw reason;
    });
    await expect(path.checkIntegrity()).rejects.toBe(reason);
    expect(scans()).toBeGreaterThan(0);
    spy.mockRestore();
    const refused = refuseSort(store);
    expect((await path.checkIntegrity()).ok).toBe(true);
    // The scan of a sort refused, and that of the comparison without one.
    expect(scans()).toBeGreaterThan(sorted);
    refused.mockRestore();
    await store.harness.close();
  });

  it("ends every check, running or queued, when the path closes", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { path, harness } = store;
    let steps = 0,
      after = -1;
    // One step may be under way when the close comes, and none begins later.
    const nextWithKeys = Reflect.get(StreamingRangeCursor.prototype, "nextWithKeys");
    vi.spyOn(StreamingRangeCursor.prototype, "nextWithKeys").mockImplementation(function (
      this: StreamingRangeCursor,
      out,
      keys,
    ) {
      steps++;
      if (after >= 0) after++;
      return nextWithKeys.call(this, out, keys);
    });
    const ends: unknown[] = [];
    const checks = Array.from({ length: 5 }, () =>
      path.checkIntegrity().then(
        () => ends.push("reported"),
        (error: unknown) => ends.push(error),
      ),
    );
    while (steps < 3) await new Promise((resolve) => setImmediate(resolve));
    after = 0;
    const closing = harness.close();
    await expect(path.checkIntegrity()).rejects.toBeInstanceOf(WritePathClosedError);
    await closing;
    // The close waited for them: none reads, or holds memory, once it is done.
    expect(ends).toHaveLength(5);
    for (const end of ends) expect(end).toBeInstanceOf(WritePathClosedError);
    expect(after).toBeLessThanOrEqual(1);
    expect(harness.governor.usedBytes).toBe(0);
    await Promise.all(checks);
    await expect(path.checkIntegrity()).rejects.toBeInstanceOf(WritePathClosedError);
  });

  it("waits for the check before it, but not once it is cancelled", async () => {
    const store = await setUp({ ...SHAPE, ...SORTS["in pieces"] });
    const { path } = store;
    const ended: string[] = [];
    const run = (name: string, signal?: AbortSignal, verifyIndexes = true) =>
      path.checkIntegrity({ verifyIndexes, ...(signal === undefined ? {} : { signal }) }).then(
        (report) => {
          expect(report.ok).toBe(true);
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
      third = run("storage only", undefined, false),
      fourth = run("fourth");
    controller.abort(new Error("test: enough"));
    await second;
    expect(ended).toEqual(["second cancelled"]);
    await Promise.all([first, third, fourth]);
    expect(ended).toEqual(["second cancelled", "first", "storage only", "fourth"]);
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
    // The second run finds the page cache as the later ones do.
    for (let run = 0; run < 2; run++) await during(Infinity, () => undefined);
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
  }, 60_000);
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
              if (store.rows.some((row) => row.laterNull))
                reach.reach("a null in a later key column");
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
