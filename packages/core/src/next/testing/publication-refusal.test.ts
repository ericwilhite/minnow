/**
 * Every metadata charge a publication makes before its durable switch may be refused.
 *
 * Law (write/budget.ts `MetadataBudget.retry`): the refused work unwinds its provisional
 * allocations, writers and locks, then waits and runs again. So one refusal, at any charge of any
 * publication, changes nothing but time: the retry publishes, every later publication takes the
 * lock, no charge is left behind, and every row and index is right.
 *
 * Found by a mixed load at a 32 MB cap (2026-12-23): the unchanged publication an idle spill makes
 * was refused its extent writer while it held the publication lock, outside the `try` that
 * releases it. Its retry waited for that lock, and so did every flush, merge and publication
 * after it, forever; a GROUP BY that waited for the idle writer's memory hung with them.
 *
 * Each case refuses charge number `k` of every publication (the first attempt only, so the retry
 * may finish), for every `k` up to the most charges any publication makes. `testing/publication-funding.test.ts`
 * covers the other side of the switch, where nothing may be refused.
 */
import { AsyncLocalStorage } from "node:async_hooks";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, PUBLICATION_REFUSAL_REACH } from "../../testing/reach.js";
import { ftsDef } from "../access/fts-def.js";
import { RootMemory } from "../storage/root-memory.js";
import { pinBytes } from "../storage/root-pins.js";
import { MetadataBudget, MetadataPressure } from "../write/budget.js";
import type { PublicationKind } from "../write/engine.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

vi.setConfig({ testTimeout: 240_000, hookTimeout: 60_000 });

const reach = createReach("publication refusal", PUBLICATION_REFUSAL_REACH);
const MiB = 1024 * 1024;
/** One case's whole workload takes well under a second; a publication that waits forever fails here. */
const STUCK_MS = 20_000;
const KINDS = ["flush", "merge", "recycle", "idle", "fts", "compact", "stage"] as const;
type Kind = (typeof KINDS)[number];

const METHODS = ["allocate", "preflightAllocation"] as const;
const original = Object.getOwnPropertyDescriptors(MetadataBudget.prototype);
const lease = Object.getOwnPropertyDescriptor(RootMemory.prototype, "descriptorLease") as {
  value: (
    this: RootMemory,
    ...args: Parameters<RootMemory["descriptorLease"]>
  ) => { close(): void };
};
const restore = () => {
  for (const name of METHODS) Object.defineProperty(MetadataBudget.prototype, name, original[name]);
  Object.defineProperty(RootMemory.prototype, "descriptorLease", lease);
};
afterEach(restore);

/** One publication attempt: its kind, and the charges it has asked for so far. */
interface Attempt {
  readonly kind: PublicationKind;
  charges: number;
  readonly refuses: boolean;
  switched: boolean;
}

/** Refuses charge `k` (from 1; 0 refuses none) of each publication's first attempt. */
function refuseCharge(k: number) {
  const inside = new AsyncLocalStorage<Attempt | undefined>();
  const retrying = new Set<PublicationKind>();
  const most = new Map<PublicationKind, number>();
  const refused: Array<{ kind: PublicationKind; bytes: number }> = [];
  const seen = { budget: null as MetadataBudget | null };
  const charge = (budget: MetadataBudget, bytes: number) => {
    seen.budget ??= budget;
    const attempt = inside.getStore();
    if (attempt === undefined || attempt.switched || bytes <= 0) return;
    attempt.charges++;
    most.set(attempt.kind, Math.max(most.get(attempt.kind) ?? 0, attempt.charges));
    if (!attempt.refuses || attempt.charges !== k) return;
    refused.push({ kind: attempt.kind, bytes });
    retrying.add(attempt.kind);
    throw new MetadataPressure(bytes, budget.grant.allocated + bytes);
  };
  for (const name of METHODS) {
    const method = original[name].value as (this: MetadataBudget, ...args: number[]) => unknown;
    Object.defineProperty(MetadataBudget.prototype, name, {
      configurable: true,
      writable: true,
      value: function (this: MetadataBudget, bytes: number, ...rest: number[]) {
        charge(this, bytes);
        return method.call(this, bytes, ...rest);
      },
    });
  }
  // An extent writer's inventory: the root bank pays for the first few, the budget for the rest.
  // Whether the bank is full depends on what else is open, so each one counts as a charge.
  Object.defineProperty(RootMemory.prototype, "descriptorLease", {
    ...lease,
    value: function (this: RootMemory, ...args: Parameters<RootMemory["descriptorLease"]>) {
      if (args[0] instanceof MetadataBudget) charge(args[0], args[1]);
      return lease.value.apply(this, args);
    },
  });
  return {
    most,
    refused,
    seen,
    publicationSwitch: (phase: "started" | "switched" | "settled", kind: PublicationKind) => {
      if (phase === "started")
        inside.enterWith({ kind, charges: 0, refuses: !retrying.delete(kind), switched: false });
      else {
        const attempt = inside.getStore();
        if (attempt?.kind === kind) attempt.switched = true;
        inside.enterWith(undefined);
      }
    },
  };
}

/** Runs every kind of publication over tables whose rows are known, refusing charge `k` of each. */
async function publishAll(k: number): Promise<ReadonlyMap<PublicationKind, number>> {
  reach.beginHistory();
  const pressure = refuseCharge(k);
  const owner = await publicOwner({
    memtableRows: 8,
    tuning: { merges: { mode: "manual", fanIn: 2 }, publicationSwitch: pressure.publicationSwitch },
  });
  const { path } = owner.core.harness;
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => owner.close(),
  });
  let step = "opening";
  let timer: ReturnType<typeof setTimeout> | undefined;
  const stuck = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      const last = pressure.refused.at(-1);
      reject(
        new Error(
          `"${step}" never finished after charge ${String(k)} of a publication was refused; ` +
            `last refused: ${last === undefined ? "none" : `${last.kind}, ${String(last.bytes)} bytes`}`,
        ),
      );
    }, STUCK_MS);
  });
  const run = <T>(name: string, work: () => Promise<T>): Promise<T> => {
    step = name;
    return Promise.race([work(), stuck]);
  };
  const sql = (text: string) => run(text, () => db.execute(text));
  /** The idle writer's reclaim, as a waiting request asks for it. */
  const spill = () =>
    run("idle spill", async () => {
      for (let round = 0; round < 4 && (await path.reclaimIdleForRetry()); round++);
    });
  let finished = false;
  try {
    const rows = new Map<number, { n: number; body: string }>();
    await sql("CREATE TABLE t (id INT PRIMARY KEY, n INT, body TEXT)");
    // An index on an empty table: only an unchanged publication settles it (kind "idle").
    await sql("CREATE INDEX t_n ON t (n)");
    await spill();
    const table = path.catalog.tableByName("t");
    const body = table?.columns.find((column) => column.name === "body");
    if (table === undefined || body === undefined) throw new Error("missing t");
    const { id: _id, ...fts } = ftsDef(1, table.id, body.id);
    void _id;
    await run("create FTS", () => owner.core.change({ kind: "createFts", fts }));
    await spill();
    let next = 0;
    const insert = async (count: number) => {
      const ids = Array.from({ length: count }, () => next++);
      for (const id of ids) rows.set(id, { n: id % 5, body: `word${String(id % 7)} other` });
      await sql(
        `INSERT INTO t VALUES ${ids.map((id) => `(${String(id)}, ${String(id % 5)}, 'word${String(id % 7)} other')`).join(", ")}`,
      );
    };
    for (let round = 0; round < 4; round++) {
      await insert(9);
      const id = next - 3;
      const row = rows.get(id);
      if (row !== undefined) rows.set(id, { ...row, n: 9 });
      await sql(`UPDATE t SET n = 9 WHERE id = ${String(id)}`);
      rows.delete(next - 5);
      await sql(`DELETE FROM t WHERE id = ${String(next - 5)}`);
      await spill();
    }
    // Three memtables of rows in one transaction, each staged as it fills, then changed.
    await run("a transaction that stages", () =>
      db.transaction(async (tx) => {
        const first = next;
        for (let part = 0; part < 3; part++) {
          await tx.execute(
            `INSERT INTO t SELECT g, g % 5, 'word' || g % 7 || ' other' FROM generate_series(${String(next)}, ${String(next + 9)}) s(g)`,
          );
          for (let id = next; id < next + 10; id++)
            rows.set(id, { n: id % 5, body: `word${String(id % 7)} other` });
          next += 10;
        }
        await tx.execute(`DELETE FROM t WHERE id = ${String(first)}`);
        rows.delete(first);
      }),
    );
    await run("merges", () => path.runMaintenance());
    await insert(3);
    await run("log recycle", () => path.recycleLog());
    await insert(3);
    await run("compact", () => db.compact());
    // The path is as usable as before: one more flush, and an unchanged publication.
    await insert(9);
    await spill();
    await run("quiesce", () => path.quiesce());
    expect(path.failure, `charge ${String(k)}`).toBeNull();
    const all = await sql("SELECT id, n, body FROM t ORDER BY id");
    expect(all.rows(), `charge ${String(k)}`).toEqual(
      [...rows].sort(([a], [b]) => a - b).map(([id, row]) => ({ id, ...row })),
    );
    const byIndex = await sql("SELECT id FROM t WHERE n = 9 ORDER BY id");
    expect(byIndex.rows(), `charge ${String(k)}`).toEqual(
      [...rows]
        .filter(([, row]) => row.n === 9)
        .map(([id]) => ({ id }))
        .sort((a, b) => a.id - b.id),
    );
    const byWord = await sql("SELECT count(*) AS c FROM t WHERE MATCH(body) AGAINST 'word3'");
    expect(Number(byWord.rows()[0]?.c), `charge ${String(k)}`).toBe(
      [...rows.values()].filter((row) => row.body.startsWith("word3 ")).length,
    );
    expect(await run("check", () => db.checkIntegrity()), `charge ${String(k)}`).toMatchObject({
      ok: true,
    });
    await run("quiesce", () => path.quiesce());
    // Nothing a refused attempt charged is left: the resident metadata and the state's own pin.
    expect(
      (pressure.seen.budget?.grant.allocated ?? 0) - path.residentMetadataBytes,
      `metadata left charged after charge ${String(k)} was refused`,
    ).toBe(pinBytes("current state"));
    // Nor a writer, its space, or a pin.
    const { writerBytes, pinCount } = owner.core.harness.space.stats;
    expect({ writerBytes, pinCount }, `left open after charge ${String(k)} was refused`).toEqual({
      writerBytes: 0,
      pinCount: 1,
    });
    // Nor a count of running publications: while one is thought to run, the idle writer keeps the
    // memory it holds for it, and a statement that needs that memory waits for good.
    const { governor } = owner.core.harness;
    const most = governor.capBytes - governor.reserveBytes - governor.permanentBytes - 3 * MiB;
    const large = { label: "a large statement", minimumBytes: most, spillable: false };
    (await run("the idle writer's memory", () => governor.admit(large))).close();
    for (const { kind } of pressure.refused) reach.reach(`${kind as Kind} refused and retried`);
    finished = true;
    return pressure.most;
  } finally {
    clearTimeout(timer);
    restore();
    // A stuck owner cannot close; the failure above is the report.
    if (finished) await owner.close();
    else void owner.close().catch(() => undefined);
  }
}

let charges: ReadonlyMap<PublicationKind, number>;
beforeAll(async () => {
  charges = await publishAll(0);
});

it("meets charges in every kind of publication", () => {
  for (const kind of KINDS) expect(charges.get(kind) ?? 0, kind).toBeGreaterThan(0);
});

// Four parts, so a failure names a quarter of the charges and no test runs for long.
it.each([1, 2, 3, 4])(
  "finishes, and leaves nothing behind, whichever charge is refused (part %i of 4)",
  async (part) => {
    const most = Math.max(...charges.values());
    for (let k = part; k <= most; k += 4) await publishAll(k);
  },
);

// Two unchanged publications at once: the timer's, for garbage past its bound, holds the lock, and
// an idle spill's waits for it. A transaction that starts meanwhile takes the writer slot, so the
// second is no longer wanted once it has the lock.
it("gives the lock back when a publication is no longer wanted", async () => {
  const gate = { held: null as (() => void) | null, let: (): void => undefined };
  const phases: string[] = [];
  const count = (phase: string) => phases.filter((seen) => seen === phase).length;
  let hold = false;
  const owner = await publicOwner({
    memtableRows: 8,
    tuning: {
      merges: { mode: "manual" },
      idleGarbageBytes: 1,
      publicationSwitch: (phase, kind) => {
        if (kind === "idle") phases.push(phase);
      },
      rootSelectionBoundary: async (phase, kind) => {
        if (!hold || phase !== "after" || kind !== "idle") return;
        hold = false;
        await new Promise<void>((resolve) => {
          gate.let = resolve;
          gate.held?.();
        });
      },
    },
  });
  const { path } = owner.core.harness;
  const db = new MinnowDatabaseClient(owner.client, {
    ready: Promise.resolve(),
    status: () => "ready",
    subscribeStatus: () => () => undefined,
    close: () => owner.close(),
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  const stuck = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error("no publication got the lock after one that was no longer wanted"));
    }, STUCK_MS);
  });
  let finished = false;
  const work = async () => {
    await db.execute("CREATE TABLE t (id INT PRIMARY KEY, n INT)");
    await db.execute("CREATE TABLE empty (id INT PRIMARY KEY, n INT)");
    const holding = new Promise<void>((resolve) => {
      gate.held = resolve;
    });
    // Each flush after the first retires pages the root before it named: the timer's garbage.
    for (let from = 0; from < 24; from += 8)
      await db.execute(
        `INSERT INTO t SELECT g, g FROM generate_series(${String(from)}, ${String(from + 7)}) s(g)`,
      );
    // Nothing is left to flush: the spill below goes straight to its publication.
    await path.reclaimIdleForRetry();
    hold = true;
    await holding;
    // Only a publication settles an index on an empty table; the one held has fixed its cut.
    await db.execute("CREATE INDEX empty_n ON empty (n)");
    phases.length = 0;
    const spill = path.reclaimIdleForRetry();
    await vi.waitFor(() => {
      expect(count("started"), "the idle spill waits for the lock").toBe(1);
    });
    await db.transaction(async (tx) => {
      await tx.execute("INSERT INTO t VALUES (100, 100)");
      gate.let();
      await spill;
    });
    expect(count("switched"), "only the publication that held the lock was made").toBe(1);
    const { flushes } = path.maintenance;
    await path.reclaimIdleForRetry();
    expect(path.maintenance.flushes, "the next flush had the lock").toBe(flushes + 1);
    expect((await db.query("SELECT count(*) AS n FROM t")).rows()).toEqual([{ n: 25 }]);
  };
  try {
    await Promise.race([work(), stuck]);
    finished = true;
  } finally {
    clearTimeout(timer);
    if (finished) await owner.close();
    else void owner.close().catch(() => undefined);
  }
});

afterAll(() => {
  reach.assertReached();
});
