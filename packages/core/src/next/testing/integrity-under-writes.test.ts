/**
 * `checkIntegrity()` beside a writer that never pauses: it ends, it reports nothing that is not
 * there, and it reports what is.
 *
 * Law: the storage guide's "Checking integrity": it may run "at any time, even while other tabs are
 * reading and writing", and "names only damage the check has found in stored data".
 *
 * The writer starts each transaction on the next event-loop turn after the one before is durable,
 * from before the check until after it. A memtable holds 256 rows, so the store publishes a root,
 * merges runs and frees extents every few transactions. A check that starts over when the store
 * changes never ends here; how long this one may take is bounded by its own audit/pin/read steps,
 * not by wall-clock time or writer commit throughput.
 *
 * Limits: simulated files and IndexedDB, one owner.
 */
import { afterAll, afterEach, describe, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
import { createReach, INTEGRITY_UNDER_WRITES_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { DATA_ALIGN, type DataRange } from "../storage/contract.js";
import type { ExtentRef, ExtentSpace, ExtentWriter } from "../storage/extents.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { need } from "../write/bytes.js";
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
} from "../write/test-support.js";

vi.setConfig({ testTimeout: heavyTestTimeout(120_000) });
const reach = createReach("next-integrity-under-writes", INTEGRITY_UNDER_WRITES_REACH);

/** Storage read steps one check may take before aborting a restart/livelock loop. */
const MAX_CHECK_READS = 16_000;
const STORES = ["file", "indexeddb"] as const;

afterEach(() => {
  vi.restoreAllMocks();
});

afterAll(() => {
  reach.assertReached();
});

/** A table no one writes, with an index, and one that is written all the time. */
async function setUp(store: (typeof STORES)[number], seed: number) {
  const random = mulberry32(seed);
  const harness = new Harness("strict", "sim", 256);
  const { disk } = harness;
  if (store === "indexeddb")
    Object.assign(harness, {
      backend: createIndexedDbBackend({
        name: "db",
        locks: new SimLocks(),
        database: () => simIndexedDb(disk),
      }),
    });
  const path = await harness.open();
  const tables: number[] = [];
  await autocommit(path, async (s) => {
    for (const name of ["quiet", "busy"]) {
      const { id } = await s.changeCatalog({
        kind: "createTable",
        table: tableInput(name, [column("id", INT, false), column("k", TEXT)]),
      });
      const tableId = need(id);
      const { columns } = need(s.catalog.table(tableId));
      await s.changeCatalog({
        kind: "createIndex",
        index: {
          tableId,
          name: `${name}_k`,
          columnIds: [need(columns[1]).id],
          unique: false,
          role: "secondary",
        },
      });
      tables.push(tableId);
    }
  });
  const [quiet, busy] = tables.map((id) => need(id)) as [number, number];
  let next = 0;
  const insert = (table: number, count: number) => {
    const ids = Array.from({ length: count }, () => next++);
    return autocommit(harness.path, (s) =>
      s
        .table(table)
        .insert(
          batch(
            ints(ids),
            texts(ids.map((id) => `${String(Math.floor(random() * 1e9))}-${String(id)}`)),
          ),
          null,
        ),
    );
  };
  const filled = 1_500 + Math.floor(random() * 1_500);
  while (next < filled) await insert(quiet, 250);
  await insert(busy, 250);
  let busyRows = 250;
  await harness.path.quiesce();

  const writer = {
    commits: 0,
    run: null as Promise<void> | null,
    stopped: false,
    failure: null as Error | null,
  };
  const deleteSome = () =>
    autocommit(harness.path, async (s) => {
      const live = await locatedRowsOf(s.view, busy);
      const doomed = live.filter(() => random() < 0.5).map(({ locator }) => locator);
      if (doomed.length > 0) await s.table(busy).delete(batch(locators(doomed, busy)), null);
      busyRows = live.length - doomed.length;
    });
  /**
   * Commits continuously (one event-loop turn per transaction) until `stop`, keeping `busy` in a
   * bounded churn window so multi-round checks under V8 coverage do not grow the table
   * exponentially while still flushing memtables, publishing roots, merging runs and freeing
   * extents throughout every check.
   */
  const start = () => {
    writer.stopped = false;
    writer.run = (async () => {
      while (!writer.stopped) {
        if (busyRows >= 700) {
          await deleteSome();
        } else {
          const count = 1 + Math.floor(random() * 60);
          await insert(busy, count);
          busyRows += count;
        }
        writer.commits++;
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
    })().catch((error: unknown) => {
      writer.failure = error instanceof Error ? error : new Error(String(error));
    });
  };
  const stop = async (mayFail = false) => {
    writer.stopped = true;
    await writer.run;
    if (writer.failure !== null && !mayFail) throw writer.failure;
  };
  /** The report of a check that began and ended while the writer ran. */
  const check = async (mayFail = false) => {
    while (writer.commits < 5 && writer.failure === null)
      await new Promise((resolve) => setTimeout(resolve, 1));
    const before = writer.commits,
      generation = harness.space.generation;
    const abort = new AbortController();
    let checkPins = 0,
      auditCalls = 0,
      readSteps = 0;
    const realPin = harness.path.pin.bind(harness.path);
    const pinSpy = vi.spyOn(harness.path, "pin").mockImplementation((options) => {
      if (options?.label === "checkIntegrity") {
        checkPins++;
        if (checkPins > 1)
          abort.abort(new Error(`The check restarted its snapshot (${String(checkPins)} pins)`));
      }
      return realPin(options);
    });
    const realAudit = harness.space.audit.bind(harness.space);
    const auditSpy = vi.spyOn(harness.space, "audit").mockImplementation((signal) => {
      auditCalls++;
      return realAudit(signal);
    });
    const realRead = harness.space.read.bind(harness.space);
    const readSpy = vi.spyOn(harness.space, "read").mockImplementation((refs, options) => {
      readSteps++;
      if (readSteps > MAX_CHECK_READS)
        abort.abort(
          new Error(`The check still ran after ${String(MAX_CHECK_READS)} storage reads`),
        );
      return realRead(refs, options);
    });
    try {
      const report = await harness.path.checkIntegrity({ signal: abort.signal });
      expect(auditCalls).toBeLessThanOrEqual(1);
      if (!mayFail) expect(auditCalls).toBe(1);
      expect(checkPins).toBeLessThanOrEqual(1);
      const during = {
        commits: writer.commits - before,
        roots: harness.space.generation - generation,
      };
      if (during.commits > 10) reach.reach("transactions committed during the check");
      if (during.roots > 2) reach.reach("roots published during the check");
      if (writer.failure !== null && !mayFail) throw writer.failure;
      return report;
    } finally {
      pinSpy.mockRestore();
      auditSpy.mockRestore();
      readSpy.mockRestore();
    }
  };
  return { harness, disk, quiet, start, stop, check };
}

type Store = Awaited<ReturnType<typeof setUp>>;

/** An extent of the index of the table no one writes. */
function quietExtent({ harness, quiet }: Store): ExtentRef {
  const view = harness.path.pin({ label: "damage" });
  try {
    const { runs } = view.internalTable(quiet).tableView;
    const run = need([...runs.values()].flat()[0]);
    return need(run.entries).extent;
  } finally {
    view.release();
  }
}

/** What only the space itself may do (storage/space.ts). */
const internals = (space: ExtentSpace) =>
  space as unknown as {
    readonly writers: Set<ExtentWriter>;
    free(ranges: Iterable<DataRange>): Promise<void>;
  };

/** Ways to damage a store that is open, and what the report then says. */
const DAMAGE: Record<
  string,
  {
    readonly stores: ReadonlyArray<(typeof STORES)[number]>;
    readonly do: (store: Store) => Promise<unknown>;
    readonly says: RegExp;
    /** The writer may be given the damaged space, notice, and end with that error. */
    readonly endsWriter?: true;
  }
> = {
  "space that no one owns": {
    stores: STORES,
    do: async ({ harness: { space } }) => {
      const writer = space.beginWrite("lost");
      const builder = writer.open(8192);
      await builder.append([new Uint8Array(8192).fill(7)]);
      await builder.seal();
      internals(space).writers.delete(writer);
    },
    says: /allocated but unaccounted space/u,
  },
  "a live extent that was freed": {
    stores: STORES,
    do: (store) => {
      const { offset, length } = quietExtent(store);
      return internals(store.harness.space).free([
        { offset, length: Math.ceil(length / DATA_ALIGN) * DATA_ALIGN },
      ]);
    },
    // (Free, or given to the writer: for its data, for another length at that offset, or for a
    // page of the root's extent list.)
    says: /extent at \d+ is free|accounted twice|overlaps|refused a publication|names its own list-page|Roots disagree on private extent length/u,
    endsWriter: true,
  },
  "a stored record that is gone": {
    stores: ["indexeddb"],
    do: (store) => {
      const { offset } = quietExtent(store);
      return simIndexedDb(store.disk).transaction(["data"], "readwrite", "strict", (tx) => {
        tx.store("data").delete(offset);
      });
    },
    says: /has no record/u,
  },
};

for (const store of STORES)
  describe(store, () => {
    for (const seed of seedsFor("next-integrity-under-writes", [1, 2, 3])) {
      it(`ends with a clean report, seed ${String(seed)}`, async () => {
        reach.beginHistory();
        const { harness, start, stop, check } = await setUp(store, seed);
        start();
        for (let round = 0; round < 3; round++)
          expect(await check()).toMatchObject({ ok: true, issues: [], checkedIndexes: 4 });
        await stop();
        expect((await harness.path.checkIntegrity()).issues).toEqual([]);
        await harness.close();
      });

      it.each(Object.entries(DAMAGE).filter(([, damage]) => damage.stores.includes(store)))(
        `reports %s, seed ${String(seed)}`,
        async (_, damage) => {
          reach.beginHistory();
          const made = await setUp(store, seed);
          made.start();
          expect((await made.check()).issues).toEqual([]);
          await damage.do(made);
          for (let round = 0; round < 2; round++) {
            const report = await made.check(damage.endsWriter);
            expect(report).toMatchObject({ ok: false, storageOk: false });
            expect(report.storageError).toMatch(damage.says);
          }
          reach.reach("damage reported");
          await made.stop(damage.endsWriter);
          const { storageError } = await made.harness.path.checkIntegrity();
          expect(storageError).toMatch(damage.says);
          await made.harness.close().catch(() => undefined);
        },
      );
    }
  });
