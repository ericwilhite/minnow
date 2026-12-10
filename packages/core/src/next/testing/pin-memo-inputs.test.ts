/**
 * The inputs of the pin memos follow every figure a view's pin reports (#71 r9 review P1 4 and its
 * N17 witness): what live readers keep (`ReaderRegistry.blockedBytes`) and a pin set's union
 * (`ViewPinSpace`) are kept under the reader registry's version, the engine's state-pin version and
 * the resident epoch (write/resident-epoch.ts).
 *
 * Law (memory/README.md "Execution admission", the memo list): a memo may only save reading an
 * unchanged figure again. Each case changes one figure without a reader opening, closing or
 * registering a hold, and checks the memoized union against the figure read fresh:
 * - a scan chunk released after its rows were flushed shrinks a hold's figure (a memtable's
 *   charge);
 * - a cold lookup through a dropped table's index runs opens run readers and grows one;
 * - a log recycle on an empty table supersedes a live view's root (the state-pin version).
 *
 * The reviewer's reductions. Before this, the first kept 18,778 B for a view holding 2,394 B and
 * lowered the governor's admission bound by 16,384 B; a real join then failed with XX000
 * (`StalePinFigureError`, preparation-credit seed 40014).
 */
import { expect, it } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { ints } from "../write/test-support.js";
import { StorageCore } from "./storage-core.js";

/** The concrete memory segment's resident hold (write/view.ts): borrows its chunks until released. */
interface Retaining {
  retainResident(chunk?: number): (() => void) | null;
}

it("a live view's pin follows a scan chunk released after its rows were flushed", async () => {
  const db = await new StorageCore(8192).open();
  const { path, governor } = db.harness;
  try {
    await db.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER)");
    await db.execute("INSERT INTO t VALUES (1, 1), (2, 2), (3, 3)");
    const view = path.pin();
    const budget = await governor.admit({ label: "scan", minimumBytes: 1 << 20, spillable: false });
    try {
      const id = view.catalog.tableByName("t")?.id;
      if (id === undefined) throw new Error("table t");
      const table = view.table(id, { budget });
      const segment = table.segments.find((entry) => entry.kind === "memory") as
        (Retaining & object) | undefined;
      const release = segment?.retainResident(0) ?? null;
      if (release === null) throw new Error("a retained scan chunk");
      try {
        await path.recycleLog();
        await path.quiesce();
        const set = view.pinSet();
        const before = set.space.union([set]);
        release();
        const holdings = { grants: [], pins: () => set };
        // Memoized: read before anything that would move a version.
        const cached = set.space.union([set]);
        const cachedBound = governor.servableNow(holdings);
        const extra = path.shared.readers.open();
        const actual = set.space.union([set]);
        const freshBound = governor.servableNow(holdings);
        path.shared.readers.close(extra);
        expect(before).toBeGreaterThan(actual);
        expect(cached).toBe(actual);
        expect(cachedBound).toBe(freshBound);
      } finally {
        release();
      }
    } finally {
      view.release();
      budget.close();
    }
  } finally {
    await db.close();
    expect(governor.usedBytes).toBe(0);
  }
});

it("a dropped table's cold index reader changes the bytes kept by an old view", async () => {
  const db = await new StorageCore(4, { merges: { mode: "off" } }).open();
  try {
    await db.execute("CREATE TABLE t(id int PRIMARY KEY)");
    for (let i = 0; i < 32; i++) await db.execute("INSERT INTO t VALUES ($1)", [i]);
    await db.harness.path.recycleLog();
    await db.harness.path.quiesce();
    const path = await db.harness.reopen();
    const view = path.pin();
    try {
      const table = view.catalog.tableByName("t");
      const key = table?.primaryKey;
      if (table === undefined || key === undefined || key === null) throw new Error("table t");
      await db.execute("DROP TABLE t");
      await path.quiesce();
      const set = view.pinSet();
      // Memoized before the lookup opens the dropped index's cold run readers.
      const before = set.space.union([set]);
      const keys = new KeyBatch({ allocate: () => true, free: () => undefined });
      const out = { probes: new Int32Array(4), locators: new Float64Array(4), count: 0 };
      try {
        if (
          !encodeKeyBatch(
            "equality",
            [{ vector: ints([2]), direction: "asc", nulls: "first" }],
            { length: 1, selection: null },
            keys,
          ).done
        )
          throw new Error("A key batch was not encoded whole");
        await view.index(table.id, key).probe(keys, out);
      } finally {
        keys.close();
      }
      const memo = set.space.union([set]);
      const extra = path.shared.readers.open();
      const fresh = set.space.union([set]);
      path.shared.readers.close(extra);
      expect(out.count).toBeGreaterThan(0);
      expect(fresh, "the cold run readers grow what the view keeps").toBeGreaterThan(before);
      expect(memo).toBe(fresh);
    } finally {
      view.release();
    }
  } finally {
    await db.close();
    expect(db.harness.governor.usedBytes).toBe(0);
  }
});

it("a log recycle on an empty table changes a live view's root without registering a hold", async () => {
  const core = await new StorageCore().open();
  const path = core.harness.path;
  try {
    await core.execute("CREATE TABLE t(v INT)");
    const view = path.pin();
    const registry = path.shared.readers;
    try {
      const set = view.pinSet();
      const before = set.space.union([set]);
      const version = registry.version;
      await path.recycleLog();
      const fresh = view.blockedBytes();
      expect(registry.version).toBe(version);
      expect(fresh).toBeGreaterThan(before);
      expect(set.space.union([set])).toBe(fresh);
    } finally {
      view.release();
    }
  } finally {
    await core.close();
  }
});

// The #71 r9 review's P3: `blockedStateBytes` takes any iterable of states, and its one-state fast
// path looked at the first two before reading them all again, so an iterator reported nothing.
it("reads the states it is given once, whatever iterable carries them", async () => {
  const db = await new StorageCore().open();
  const path = db.harness.path;
  const views: Array<{ release(): void }> = [];
  const states: Array<ReturnType<typeof path.state>> = [];
  try {
    await db.execute("CREATE TABLE t(v INT)");
    for (let i = 0; i < 2; i++) {
      views.push(path.pin());
      states.push(path.state());
      await path.recycleLog();
    }
    const shared = path.shared;
    if (shared.blockedStateBytes === undefined)
      throw new Error("the engine reports blockedStateBytes");
    const blocked = (of: Iterable<(typeof states)[number]>) => shared.blockedStateBytes?.(of) ?? -1;
    const array = blocked(states);
    expect(array, "two superseded states pinned keep something").toBeGreaterThan(0);
    expect(blocked(new Set(states).values()), "a set iterator").toBe(array);
    expect(
      blocked(
        (function* () {
          yield* states;
        })(),
      ),
      "a generator",
    ).toBe(array);
  } finally {
    for (const view of views) view.release();
    await db.close();
  }
  expect(db.harness.governor.usedBytes).toBe(0);
});
