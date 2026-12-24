/**
 * Random writes, reads, maintenance, closes and power losses while the disk fills at a random byte
 * and is freed at a random step, over the OPFS and IndexedDB backends (simulated, with a byte
 * quota), in both durabilities, for the in-page database and the worker client.
 *
 * Law (docs, storage, "Full storage"; access/write-path.ts "Full storage"):
 * - Every read answers with exactly the committed rows, full disk or not, and so do cursors, read
 *   transactions, live queries, `exportSnapshot()`, `checkIntegrity()` and `catalog()`.
 * - A write that does not fit fails with `StoreQuotaError` and never appears.
 * - Once there is room, the same database object writes again, with no reopen by the caller; an
 *   open that storage refused fails with `StoreQuotaError`, and works later.
 * - A power loss keeps every strict commit; of relaxed ones it may lose the last, each whole.
 */
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { FULL_STORAGE_REACH, createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { SessionLostError } from "../errors.js";
import { SnapshotHandleError } from "../snapshot-errors.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { LiveStore } from "../owner/live-store.js";
import { classifyError } from "../owner/classify-error.js";
import { connectClient } from "../owner/client-connect.js";
import type { StartOwner } from "../owner/connector.js";
import type { MinnowDatabaseClient } from "../owner/database-client.js";
import { MinnowDatabase } from "../owner/database.js";
import { fromWireError, ownerErrorRegistry } from "../owner/errors.js";
import { fullStorageTiming } from "../owner/full-storage-timing.js";
import type { OwnerHostStatus } from "../owner/host.js";
import { startNativeOwnerHost } from "../owner/native-boot.js";
import { SpillQuotaError, StoreQuotaError, type StorageBackend } from "../storage/contract.js";
import { createIndexedDbBackend } from "../storage/indexeddb.js";
import { createOpfsBackend } from "../storage/opfs.js";
import { QuotaDisk } from "../storage/quota-disk.test-support.js";
import { SimLocks } from "../storage/sim-disk.js";
import { simIndexedDb } from "../storage/sim-idb.js";
import { FakeLockRegistry } from "./fake-locks.js";

vi.setConfig({ testTimeout: 240_000 });
const STEPS = 45;
/** Before this step each history fills the disk during a merge or a flush. */
const DIRECTED_STEP = 15;
/** The least an owner asks the browser for before it reopens (write/engine.ts). */
const ROOM_PROBE_BYTES = 1024 * 1024;
const SEEDS = seedsFor(
  "next-full-storage-generated",
  Array.from({ length: 16 }, (_, k) => 104 + k),
);
const reach = createReach("next-full-storage-generated", FULL_STORAGE_REACH);
const CAP = 32 * 1024 * 1024;
const TIMING = { ...fullStorageTiming };
const STACKS = Error.stackTraceLimit;

beforeAll(() => {
  Object.assign(fullStorageTiming, { probeMs: 10, probeMaxMs: 40, restartMs: 100 });
  Error.stackTraceLimit = 60; // The refused write's callers name what met the full disk.
});
afterAll(() => {
  Object.assign(fullStorageTiming, TIMING);
  Error.stackTraceLimit = STACKS;
  reach.assertReached();
});

interface Cell {
  readonly v: number;
  readonly pad: number;
}
type Rows = ReadonlyMap<number, Cell>;
const listed = (rows: Rows) =>
  [...rows].sort(([a], [b]) => a - b).map(([id, { v, pad }]) => [id, v, pad]);
const key = (rows: Rows) => JSON.stringify(listed(rows));
const pause = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function deferred<T>() {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((yes, no) => {
    resolve = yes;
    reject = no;
  });
  return { promise, resolve, reject };
}

/** One browser profile: its disk, and the process (locks, owners) that uses it. */
class World {
  readonly disk: QuotaDisk;
  locks = new SimLocks();
  registry = new FakeLockRegistry();
  opening = false;

  constructor(
    readonly store: "OPFS" | "IndexedDB",
    readonly durability: "strict" | "relaxed",
    readonly client: "in-page database" | "worker client",
    seed: number,
  ) {
    this.disk = new QuotaDisk({
      seed,
      // A refused IndexedDB transaction leaves nothing; a refused file write may leave a part.
      ...(store === "IndexedDB"
        ? { refusal: () => new StoreQuotaError("IndexedDB refused space (QuotaExceededError)") }
        : { tear: seed % 3 !== 0 }),
    });
  }

  backend(locks = this.locks): StorageBackend {
    const disk = () => {
      // A process that lost power reaches nothing any more.
      if (locks !== this.locks) throw new Error("This process lost power");
      return this.disk;
    };
    return this.store === "OPFS"
      ? createOpfsBackend({
          name: "db",
          locks,
          directory: {
            getFileHandle: async (name) => ({
              createSyncAccessHandle: async () => disk().open(name, true),
            }),
          },
        })
      : createIndexedDbBackend({ name: "db", locks, database: async () => simIndexedDb(disk()) });
  }

  async open(): Promise<MinnowDatabaseClient> {
    this.opening = true;
    try {
      const options = { memoryLimitBytes: CAP, durability: this.durability };
      if (this.client === "in-page database")
        return await MinnowDatabase.open({ backend: this.backend(), ...options });
      const db = connectClient({
        database: "db",
        locks: this.registry.context(),
        openBroker: null,
        startOwner: this.#host(options),
        announcements: false,
        lifecycleTarget: null,
        context: () => ({
          kind: "page",
          visible: true,
          platform: { mobile: false },
          superseded: false,
        }),
      });
      try {
        await db.ready();
      } catch (error) {
        this.refusedOpen = db;
        throw error;
      }
      return db;
    } finally {
      this.opening = false;
    }
  }
  /** The worker client of an open that failed: it stays, and works once there is room. */
  refusedOpen: MinnowDatabaseClient | null = null;

  #host(options: { memoryLimitBytes: number; durability: "strict" | "relaxed" }): StartOwner {
    const { registry, locks } = this;
    return (init) => {
      const ready = deferred<string>();
      const stopped = deferred<"closing">();
      ready.promise.catch(() => undefined);
      stopped.promise.catch(() => undefined);
      const host = startNativeOwnerHost(
        { ...init, t: "minnow:host" },
        () => this.backend(locks),
        options,
        {
          locks: registry.context(),
          post: (status: OwnerHostStatus) => {
            if (status.t === "minnow:ready") ready.resolve(status.ownerId);
            else if (status.t === "minnow:stopped") stopped.resolve("closing");
            else if (status.t === "minnow:failed")
              ready.reject(fromWireError(status.error, ownerErrorRegistry));
          },
        },
      );
      host.catch((error: unknown) => {
        ready.reject(error);
        stopped.resolve("closing"); // As the worker's handle does for a start that failed.
      });
      return {
        ready: ready.promise,
        stopped: stopped.promise,
        lifecycle: () => undefined,
        stepDown: (reason: "closing") =>
          host.then(
            (owner) => owner.stop(reason, true),
            () => undefined,
          ),
        terminate: () => void host.then((owner) => owner.stop("closing", false)).catch(() => 0),
      };
    };
  }

  /** Power is lost: every process of the profile is gone. */
  powerLoss(): void {
    this.disk.powerLoss();
    this.locks = new SimLocks();
    this.registry = new FakeLockRegistry();
  }
}

function met(
  stack: string,
): "full during the log write" | "full during a merge" | "full during a flush" | null {
  if (stack.includes("LogAppender")) return "full during the log write";
  if (/#merge|#compactTablePass|#compactMergeIndexRuns/.test(stack)) return "full during a merge";
  if (stack.includes("#writeFlushBatch")) return "full during a flush";
  return null;
}

const quota = (error: unknown): boolean => {
  if (!(error instanceof StoreQuotaError)) return false;
  expect(classifyError(error)).toMatchObject({ kind: "quota", mayHavePublished: false });
  return true;
};

const shapes = (["OPFS", "IndexedDB"] as const).flatMap((store) =>
  (["strict", "relaxed"] as const).flatMap((durability) =>
    (["in-page database", "worker client"] as const).map((client) => ({
      store,
      durability,
      client,
    })),
  ),
);

for (const seed of SEEDS) {
  const shape = shapes[seed % shapes.length];
  if (shape === undefined) throw new Error("no shape");
  it(`serves every committed row on a full disk (${shape.store}, ${shape.durability}, ${shape.client}, seed ${String(seed)})`, async () => {
    reach.beginHistory();
    for (const state of [shape.store, shape.durability, shape.client] as const) reach.reach(state);
    const random = mulberry32(seed);
    const int = (below: number) => Math.floor(random() * below);
    const world = new World(shape.store, shape.durability, shape.client, seed);
    const { disk } = world;
    disk.onRefuse = () => {
      const state = world.opening ? "full during open" : met(new Error().stack ?? "");
      if (state !== null) reach.reach(state);
    };
    const trace: string[] = [];
    let rows: Rows = new Map();
    /** Every state since the last one known stored: what a power loss may go back to. */
    let floor: Rows[] = [rows];
    /** A state a write cut off by a power loss may have reached. */
    let maybe: Rows | null = null;
    let version = 0;
    let nextId = 0;
    /** Whether the table was created since the last open, so not yet known stored. */
    let unproven = true;
    let extras = 0;
    let live: LiveStore<{ n: number; s: number }> | null = null;
    let db!: MinnowDatabaseClient;
    const full = () => disk.quota !== Infinity && disk.refused.length > 0;

    const read = async (): Promise<string> => {
      const result = await db.query<{ id: number; v: number; n: number }>(
        "SELECT id, v, length(pad) AS n FROM t ORDER BY id",
      );
      return JSON.stringify(result.rows().map((row) => [row.id, row.v, row.n]));
    };
    const watch = () => {
      live = db.liveQuery("SELECT count(*)::int AS n, coalesce(sum(v), 0)::int AS s FROM t");
      live.subscribe(() => undefined);
    };
    const check = async () => {
      expect(await read()).toBe(key(rows));
      let s = 0;
      for (const cell of rows.values()) s += cell.v;
      await expect
        .poll(
          () => {
            const seen = live?.getSnapshot();
            // The small memory cap can refuse a live query while a write runs, full disk or not
            // (53200, "retry"): subscribe again, as an application would.
            if (seen?.status === "error" && seen.error instanceof MemoryAdmissionError) {
              void live?.close();
              watch();
              return "refused memory";
            }
            return seen?.status === "error" ? String(seen.error) : seen?.rows;
          },
          { timeout: 5_000 },
        )
        .toEqual([{ n: rows.size, s }]);
      if (full()) {
        reach.reach("reads while full");
        reach.reach("live rows while full");
      }
    };
    /** Opens the store (again) and adopts what it holds, which must be an allowed state. */
    const open = async (lossy: boolean) => {
      const wasFull = full();
      try {
        db = await world.open();
      } catch (error) {
        expect(quota(error), String(error)).toBe(true);
        // Only a store never opened, or one whose owner record needs a new IndexedDB
        // transaction, may need space to open.
        expect(shape.store === "IndexedDB" || nextId === 0).toBe(true);
        const refusedClient = world.refusedOpen;
        world.refusedOpen = null;
        if (refusedClient !== null) {
          await expect(refusedClient.query("SELECT 1")).rejects.toSatisfy(quota);
          disk.free();
          await expect
            .poll(
              () =>
                refusedClient.query("SELECT 1").then(
                  () => true,
                  () => false,
                ),
              {
                timeout: 20_000,
              },
            )
            .toBe(true);
          db = refusedClient;
        } else {
          disk.free();
          db = await world.open();
        }
        reach.reach("failed open recovered");
      }
      // A relaxed loss before the first reopen may take the table itself: the same as no rows.
      if (nextId === 0 || (lossy && unproven)) await create();
      else unproven = false;
      const found = await read();
      const allowed = [...(lossy ? floor : [rows]), ...(maybe === null ? [] : [maybe])];
      const state = allowed.reverse().find((candidate) => key(candidate) === found);
      expect(
        state === undefined ? found : "allowed",
        `rows after ${lossy ? "a loss" : "a close"}; expected ${key(rows)}`,
      ).toBe("allowed");
      rows = state ?? rows;
      floor = [rows];
      maybe = null;
      if (wasFull && full()) reach.reach("reopened while full");
      watch();
      await check();
    };
    const create = async () => {
      for (;;) {
        try {
          await db.execute(
            "CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v INTEGER, pad TEXT)",
          );
          await db.execute("CREATE INDEX IF NOT EXISTS t_v ON t (v)");
          nextId ||= 1;
          return;
        } catch (error) {
          expect(quota(error), String(error)).toBe(true);
          disk.free();
          await pause(20);
        }
      }
    };
    /** One write, and the rows if it commits. */
    const change = (): { sql: string; next: Rows; kind: "insert" | "update" | "delete" } => {
      const next = new Map(rows);
      const v = ++version;
      const roll = random();
      const from = int(nextId + 1);
      const to = from + int(200);
      if (roll < 0.6 || rows.size === 0) {
        const count = 1 + int(random() < 0.3 ? 400 : 40);
        const pad = int(random() < 0.3 ? 3_000 : 200);
        const first = nextId;
        nextId += count;
        for (let id = first; id < nextId; id++) next.set(id, { v, pad });
        const text = `repeat(md5(g::text), ${String(Math.ceil(pad / 32))})`;
        return {
          sql: `INSERT INTO t SELECT g, ${String(v)}, substr(${text}, 1, ${String(pad)}) FROM generate_series(${String(first)}, ${String(nextId - 1)}) s(g)`,
          next,
          kind: "insert",
        };
      }
      const where = `WHERE id BETWEEN ${String(from)} AND ${String(to)}`;
      if (roll < 0.8) {
        for (const [id, cell] of next) if (id >= from && id <= to) next.set(id, { ...cell, v });
        return { sql: `UPDATE t SET v = ${String(v)} ${where}`, next, kind: "update" };
      }
      if (roll < 0.97) {
        for (const id of rows.keys()) if (id >= from && id <= to) next.delete(id);
        return { sql: `DELETE FROM t ${where}`, next, kind: "delete" };
      }
      return { sql: "TRUNCATE t", next: new Map(), kind: "delete" };
    };
    const write = async (): Promise<boolean> => {
      const { sql, next, kind } = change();
      try {
        await db.execute(sql);
        rows = next;
        floor.push(rows);
        return true;
      } catch (error) {
        // One whose rows need temporary space of their own may fail for that; the store goes on.
        expect(
          quota(error) || error instanceof SpillQuotaError,
          `${sql.slice(0, 40)}: ${String(error)}`,
        ).toBe(true);
        expect(disk.refused.length).toBeGreaterThan(0);
        reach.reach("write refused");
        if (kind === "delete") reach.reach("delete refused");
        return false;
      }
    };
    const refusedOr = async (
      state: "schema change refused" | "compact refused",
      run: Promise<unknown>,
    ) => {
      await run.catch((error: unknown) => {
        expect(quota(error), String(error)).toBe(true);
        reach.reach(state);
      });
    };
    /**
     * Cursors, transactions and exports may end with an owner that reopens, which it does only
     * once `probeStorage` found room: a cut file leaves some of its own on a disk still full.
     */
    const spanning = async (run: () => Promise<void>) => {
      const before = full();
      try {
        await run();
        return before && full();
      } catch (error) {
        const replaced = error instanceof SessionLostError || error instanceof SnapshotHandleError;
        if (replaced && disk.roomiest >= ROOM_PROBE_BYTES) return false;
        throw error;
      }
    };
    /**
     * Fills the disk exactly when a merge, or a flush, asks for room. A random byte seldom hits
     * either: most of their pages fit the space earlier ones freed. An IndexedDB write comes from
     * a later commit, whose callers no longer name the work: there, one of the first writes.
     */
    const fillDuring = async (work: "full during a merge" | "full during a flush") => {
      disk.free();
      await expect.poll(write, { timeout: 30_000, interval: 20 }).toBe(true);
      disk.refused.length = 0;
      let writes = int(24);
      const armed = () => disk.onGrow !== null;
      disk.onGrow = () => {
        const now = shape.store === "OPFS" ? met(new Error().stack ?? "") === work : writes-- === 0;
        if (!now) return;
        disk.onGrow = null;
        disk.fill(int(4_096));
      };
      for (let k = 0; k < 12 && armed(); k++) {
        if (!(await write())) break;
        await refusedOr("compact refused", db.compact());
      }
      disk.onGrow = null;
    };
    const steps: ReadonlyArray<readonly [weight: number, name: string, run: () => Promise<void>]> =
      [
        [14, "write", async () => void (await write())],
        [6, "read", check],
        [
          2,
          "cursor",
          async () => {
            const ran = await spanning(async () => {
              let n = 0;
              for await (const batch of db.cursor("SELECT id, pad FROM t"))
                n += batch.rows().length;
              expect(n).toBe(rows.size);
            });
            if (ran) reach.reach("a cursor while full");
          },
        ],
        [
          2,
          "read transaction",
          async () => {
            const ran = await spanning(async () => {
              await db.transaction(
                async (tx) => {
                  for (let k = 0; k < 2; k++) {
                    const count = await tx.query<{ n: number }>("SELECT count(*) AS n FROM t");
                    expect(Number(count.rows()[0]?.n)).toBe(rows.size);
                  }
                },
                { readOnly: true },
              );
            });
            if (ran) reach.reach("a read transaction while full");
          },
        ],
        [
          1,
          "export",
          async () => {
            let bytes: Uint8Array = new Uint8Array(0);
            const ran = await spanning(async () => {
              bytes = await db.exportSnapshot();
            });
            if (ran) reach.reach("export while full");
            if (bytes.length === 0) return;
            const elsewhere = new World("OPFS", "strict", "in-page database", 1);
            const target = await elsewhere.open();
            await target.importSnapshot(bytes); // Ends its client; a new one reads the copy.
            await target.close();
            const copy = await elsewhere.open();
            const n = await copy.query<{ n: number }>("SELECT count(*) AS n FROM t");
            expect(Number(n.rows()[0]?.n)).toBe(rows.size);
            await copy.close();
          },
        ],
        [
          1,
          "integrity",
          async () => {
            const wasFull = full();
            const report = await db.checkIntegrity();
            expect(report).toMatchObject({ ok: true, issues: [] });
            if (wasFull && full()) reach.reach("integrity check while full");
          },
        ],
        [
          1,
          "catalog",
          async () => {
            const wasFull = full();
            expect((await db.catalog()).tables.map((table) => table.name)).toContain("t");
            if (wasFull && full()) reach.reach("schema read while full");
          },
        ],
        [
          1,
          "schema",
          async () => {
            const name = `extra_${String(++extras)}`;
            // An index over the stored rows writes data pages; a table only writes the log.
            const [create, drop] =
              random() < 0.5
                ? [`CREATE INDEX ${name} ON t (pad, v)`, `DROP INDEX ${name}`]
                : [`CREATE TABLE ${name} (id INTEGER PRIMARY KEY)`, `DROP TABLE ${name}`];
            await refusedOr(
              "schema change refused",
              db.execute(create).then(async () => {
                for (;;) {
                  const dropped = await db.execute(drop).then(
                    () => true,
                    (error: unknown) => {
                      expect(quota(error), String(error)).toBe(true);
                      return false;
                    },
                  );
                  if (dropped) return;
                  disk.free();
                  await pause(20);
                }
              }),
            );
          },
        ],
        [3, "compact", () => refusedOr("compact refused", db.compact())],
        [
          2,
          "fill during maintenance",
          async () => {
            if (full()) return;
            let bytes = 0;
            for (const cell of rows.values()) bytes += 20 + cell.pad;
            disk.refused.length = 0;
            disk.fill(int(bytes));
            if (random() < 0.6) await refusedOr("compact refused", db.compact());
            else
              await refusedOr(
                "schema change refused",
                db
                  .execute(`CREATE INDEX IF NOT EXISTS t_extra ON t (pad, v)`)
                  .then(() => db.execute("DROP INDEX t_extra")),
              );
          },
        ],
        [
          4,
          "fill",
          async () => {
            if (full()) return;
            disk.refused.length = 0;
            disk.fill(int(random() < 0.5 ? 20_000 : 1_500_000));
            // Until something meets it: writes, or the maintenance they start.
            for (let k = 0; k < 30 && !full(); k++) if (!(await write())) break;
          },
        ],
        [
          2,
          "free",
          async () => {
            const wasFull = full();
            disk.free();
            if (!wasFull || (await write())) return;
            await expect.poll(write, { timeout: 30_000, interval: 20 }).toBe(true);
            reach.reach("recovered without reopen");
          },
        ],
        [
          2,
          "reopen",
          async () => {
            const wasFull = full();
            if (wasFull) reach.reach("closed while full");
            // A relaxed close that could not store its last commits says so.
            const lost = await db.close().then(
              () => false,
              (error: unknown) => {
                expect(
                  quota(error),
                  error instanceof AggregateError
                    ? error.errors.map(String).join(" + ")
                    : String(error),
                ).toBe(true);
                return true;
              },
            );
            if (lost) expect(shape.durability).toBe("relaxed");
            // A worker client's close does not wait for what its owner could still store.
            await open(
              lost ||
                (wasFull && shape.durability === "relaxed" && shape.client === "worker client"),
            );
          },
        ],
        [
          2,
          "power loss",
          async () => {
            if (full()) reach.reach("power loss while full");
            if (random() < 0.5) {
              const { sql, next } = change();
              const cut = db.execute(sql).then(
                () => floor.push((rows = next)),
                () => (maybe = next),
              );
              for (let k = int(12); k > 0; k--) await pause(0);
              world.powerLoss();
              reach.reach("power loss during a write");
              await Promise.race([cut, pause(50)]);
              maybe ??= next;
            } else world.powerLoss();
            const gone = db;
            await Promise.race([gone.close().catch(() => undefined), pause(200)]);
            await open(shape.durability === "relaxed");
          },
        ],
      ];
    const total = steps.reduce((sum, [weight]) => sum + weight, 0);

    if (random() < 0.4) disk.fill(int(random() < 0.5 ? 2_000 : 200_000));
    try {
      await open(false);
      for (let step = 0; step < STEPS; step++) {
        if (step === DIRECTED_STEP) {
          trace.push("fill during a merge or flush");
          await fillDuring(seed % 16 < 8 ? "full during a merge" : "full during a flush");
          await check();
        }
        let at = random() * total;
        const chosen = steps.find(([weight]) => (at -= weight) < 0) ?? steps[0];
        if (chosen === undefined) break;
        trace.push(`${chosen[1]}${full() ? " (full)" : ""}`);
        await chosen[2]();
        if (random() < 0.5) await check();
      }
      disk.free();
      await expect.poll(write, { timeout: 30_000, interval: 20 }).toBe(true);
      await check();
      expect(await db.checkIntegrity()).toMatchObject({ ok: true, issues: [] });
      await db.close();
      await open(false);
      await db.close();
    } catch (error) {
      throw new Error(`after ${trace.join(", ")}: ${String(error)}`, { cause: error });
    }
  });
}
