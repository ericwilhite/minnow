/**
 * The exhaustive full-disk sweep: the crash sweep's scenarios (commits, flushes, publishes, an
 * index build, log recycling, merges, a reopen), with the disk full from each growing write in
 * turn, half of them after part of the write landed.
 *
 * Law (access/write-path.ts "Full storage", storage/contract.ts "Refused space"): a refused write
 * fails with `StoreQuotaError` and was not stored; every later one is refused as well; reads
 * answer exactly the acknowledged rows, from the same path, from one reopened on the full disk
 * and after a power loss; once there is room and the store is opened again, all of them are there
 * and writing goes on.
 *
 * Relaxed durability acknowledges a commit before it is stored: those commits stay readable, and
 * once `probeStorage` found room they are stored, so even a power loss keeps them.
 *
 * `MINNOW_FULL_STEP=n` starts each sweep at growing write n (to replay a failure first).
 */
import { describe, expect, it, vi } from "vitest";
import { StoreQuotaError } from "../storage/contract.js";
import { quotaRefusal } from "../storage-errors.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import {
  MEMTABLE_ROWS,
  type Outcome,
  indexBuildScenario,
  scenario,
  stagedScenario,
  verify,
} from "./crash-sweep.test-support.js";
import type { WritePathImpl } from "./engine.js";
import { autocommit, batch, Harness, ints, rowsOf } from "./test-support.js";

vi.setConfig({ testTimeout: 1_800_000 });

const refusal = () => new StoreQuotaError("The disk refused a write");

const live = (outcome: Outcome) =>
  [...outcome.acked].filter(([, state]) => state !== "deleted").sort(([a], [b]) => a - b);

async function read(path: WritePathImpl): Promise<Array<[number, number]>> {
  const table = path.catalog.tableByName("t");
  if (table === undefined) return [];
  const view = path.pin();
  try {
    return (await rowsOf(view, table.id))
      .map((row): [number, number] => [Number(row[0]), Number(row[1])])
      .sort(([a], [b]) => a - b);
  } finally {
    view.release();
  }
}

/**
 * A refused commit was not stored: every id it touched is as it was before. `applied` is for a
 * relaxed one acknowledged before the refusal (the scenarios wait for durability in both modes):
 * then every id is as the commit left it.
 */
function settle(outcome: Outcome, applied = false): void {
  for (const [id, states] of outcome.uncertain) {
    const state = states[applied ? states.length - 1 : 0];
    if (state === undefined || state === "absent") outcome.acked.delete(id);
    else outcome.acked.set(id, state);
  }
  outcome.uncertain.clear();
}

async function refusedWrite(path: WritePathImpl): Promise<void> {
  const table = path.catalog.tableByName("t");
  if (table === undefined) return;
  const write = autocommit(path, (s) =>
    s.table(table.id).insert(batch(ints([7_777]), ints([1])), null),
  );
  await expect(write).rejects.toBeInstanceOf(StoreQuotaError);
}

async function sweep(
  make: (disk: QuotaDisk) => Harness,
  run: (harness: Harness, outcome: Outcome) => Promise<void> = scenario,
  { relaxed = false, indexedDb = false } = {},
): Promise<{ readonly refused: ReadonlySet<string>; readonly frozen: number }> {
  const empty = (): Outcome => ({
    acked: new Map(),
    uncertain: new Map(),
    atomic: [],
    replacements: [],
    indexes: [],
  });
  const clean = new QuotaDisk();
  await run(make(clean), empty());
  const refused = new Set<string>();
  let frozen = 0;
  for (let at = Number(process.env.MINNOW_FULL_STEP ?? 0); at < clean.growths; at++) {
    const disk = new QuotaDisk({
      seed: at,
      refuseAt: at,
      tear: at % 2 === 1 && !indexedDb,
      refusal,
    });
    const outcome = empty();
    const harness = make(disk);
    let phase = "the scenario";
    try {
      const error = await run(harness, outcome).then(
        () => null,
        (thrown: unknown) => (thrown instanceof Error ? thrown : new Error(String(thrown))),
      );
      disk.refused.forEach((file) => refused.add(file));
      // Timers can give this run fewer writes than the clean one, or a refusal only maintenance
      // met after the last commit.
      if (error !== null) expect(quotaRefusal(error), String(error)).not.toBeNull();
      const path = harness.path as WritePathImpl | undefined;
      let applied = false;
      if (relaxed && path !== undefined && !path.closed) {
        const rows = new Map(await read(path));
        const [first] = outcome.uncertain;
        applied =
          first !== undefined && (rows.get(first[0]) ?? "deleted") === (first[1].at(-1) ?? null);
      }
      settle(outcome, applied);
      if (path !== undefined && !path.closed) {
        frozen += 1;
        phase = "while full";
        expect(path.failure).toBeNull();
        expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
        expect(await read(path), "rows while full").toEqual(live(outcome));
        await refusedWrite(path);
        await expect(path.probeStorage(), "no room yet").rejects.toBeInstanceOf(StoreQuotaError);
        expect(await read(path), "rows after a refused write").toEqual(live(outcome));
        // Power is lost, or the owner closes: with the disk still full, or after room was found.
        phase = "with room again";
        const room = at % 4 < 2;
        if (room) {
          disk.free();
          await path.probeStorage();
          expect(await read(path), "rows once there is room").toEqual(live(outcome));
        }
        phase = "close";
        if (at % 8 < 4) disk.powerLoss();
        await harness.close().catch((closing: unknown) => {
          // Relaxed commits acknowledged and never stored: the close says so.
          if (at % 8 >= 4 && !(relaxed && !room && quotaRefusal(closing) !== null)) throw closing;
        });
        // Those may be lost, each whole (testing/full-storage-generated.test.ts checks which).
        if (relaxed && !room) continue;
      } else if (disk.crashes === 0) disk.powerLoss();
      // An IndexedDB owner writes its record in a new transaction, so it may need room to open.
      if (outcome.acked.size > 0 && disk.quota !== Infinity && !indexedDb) {
        // No new space for a reopen: the disk stays exactly full.
        disk.fill();
        phase = "reopen while full";
        const reopened = make(disk);
        expect(await read(await reopened.open()), "rows reopened while full").toEqual(
          live(outcome),
        );
        await reopened.close();
      }
      disk.free();
      phase = "reopen with room";
      await verify(make(disk), outcome);
    } catch (error) {
      throw new Error(
        `Full from growing write ${String(at)} of ${String(clean.growths)}, ${phase} (${disk.refused.join(", ")}): ${String(error)}`,
        { cause: error },
      );
    }
  }
  console.info(
    `full-disk sweep: ${String(clean.growths)} writes, ${String(frozen)} left a path open, refused ${[...refused].join(", ")}`,
  );
  return { refused, frozen };
}

const small =
  (
    tuning: ConstructorParameters<typeof Harness>[4] = {},
    durability: "strict" | "relaxed" = "strict",
  ) =>
  (disk: QuotaDisk) =>
    new Harness(durability, "sim", MEMTABLE_ROWS, disk, tuning);

/** The same write path over the IndexedDB backend, whose session queues writes in batches. */
const overIndexedDb = (durability: "strict" | "relaxed") => (disk: QuotaDisk) => {
  const harness = new Harness(durability, "sim", MEMTABLE_ROWS, disk, { merges: { mode: "off" } });
  return Object.assign(harness, {
    backend: createIndexedDbBackend({
      name: "db",
      locks: new SimLocks(),
      database: () => simIndexedDb(disk),
    }),
  });
};

describe("full-disk sweep", () => {
  it("keeps exactly the acknowledged rows when any write of commit, flush or publish is refused", async () => {
    const { refused, frozen } = await sweep(small({ merges: { mode: "off" } }));
    expect([...refused]).toEqual(expect.arrayContaining(["log", "data"]));
    expect(frozen).toBeGreaterThan(0);
  });

  it("does so while the log is recycled", async () => {
    await sweep(small({ logRecycleBytes: 400, merges: { mode: "off" } }));
  });

  it("does so while a large transaction stages its rows", async () => {
    await sweep(small({ merges: { mode: "off" } }), stagedScenario);
  });

  it("does so while an index is built and rows are merged", async () => {
    await sweep(small(), indexBuildScenario);
  });

  it("does so over IndexedDB, whose refused transactions leave nothing", async () => {
    await sweep(overIndexedDb("strict"), scenario, { indexedDb: true });
    await sweep(overIndexedDb("relaxed"), scenario, { indexedDb: true, relaxed: true });
  });

  it("opens full, not failed, when space was refused before the write path listened", async () => {
    const harness = small()(new QuotaDisk());
    const outcome: Outcome = {
      acked: new Map(),
      uncertain: new Map(),
      atomic: [],
      replacements: [],
      indexes: [],
    };
    await scenario(harness, outcome);
    // As an IndexedDB write of the space's own opening, which settles after it.
    harness.onSpace = (space) => space.refuse?.(refusal());
    const path = await harness.open();
    expect(path.failure).toBeNull();
    expect(path.storageFull).toBeInstanceOf(StoreQuotaError);
    expect(await read(path)).toEqual(live(outcome));
    await refusedWrite(path);
    harness.onSpace = null;
    await harness.close();
  });

  it("stores what relaxed commits acknowledged once there is room", async () => {
    await sweep(small({ merges: { mode: "off" } }, "relaxed"), scenario, { relaxed: true });
    await sweep(small({ logRecycleBytes: 400, merges: { mode: "off" } }, "relaxed"), scenario, {
      relaxed: true,
    });
    await sweep(small({ merges: { mode: "off" } }, "relaxed"), stagedScenario, { relaxed: true });
  });
});
