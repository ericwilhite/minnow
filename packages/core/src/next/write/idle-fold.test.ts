/**
 * The idle fold (F8, beside ruling R10's idle publish). Committed rows below the memtable bound
 * used to stay resident until a flush the bound or memory pressure forced, so every read copied
 * and sized them. Once the database is idle after a write, or after recovery replays the log, a
 * table's live memtable with at least `foldRows` rows is frozen and flushed into a stored group.
 * The fold is an ordinary flush: crash-safe by the flush's publication order, never on the writer
 * slot, sliced on the task clock, deferred while a reader is live, and cancelled by close.
 */
import { describe, expect, it } from "vitest";
import { SimDisk } from "../storage/sim-disk.js";
import type { WritePathImpl } from "./engine.js";
import type { BackgroundHost } from "../task.js";
import { probe, sweep, verify, type Outcome } from "./crash-sweep.test-support.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
} from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };
const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
/** Several idle intervals: long enough that a fold that was due would have run. */
const SETTLE_MS = 600;

/** Polls until `done` holds; fails after 5 s (a slow machine only delays a fold). */
async function until(done: () => boolean): Promise<void> {
  const deadline = performance.now() + 5000;
  while (!done()) {
    if (performance.now() > deadline) throw new Error("timed out waiting for the idle fold");
    await pause(10);
  }
}

async function table(path: WritePathImpl, name = "t"): Promise<number> {
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput(name, [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  return t;
}

async function insert(path: WritePathImpl, t: number, from: number, rows: number): Promise<void> {
  const ids = Array.from({ length: rows }, (_, k) => from + k);
  await autocommit(path, (s) =>
    s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 3))), null),
  );
}

/** Rows of `t` that a read finds in memtables rather than in stored groups. */
function residentRows(path: WritePathImpl, t: number): number {
  const view = path.pin();
  try {
    return view
      .table(t, { budget: FREE })
      .segments.filter((segment) => segment.kind !== "group")
      .reduce((sum, segment) => sum + segment.rowCount, 0);
  } finally {
    view.release();
  }
}

async function ids(path: WritePathImpl, t: number): Promise<number[]> {
  const view = path.pin();
  try {
    return (await rowsOf(view, t)).map((row) => Number(row[0])).sort((a, b) => a - b);
  } finally {
    view.release();
  }
}

const range = (from: number, rows: number) => Array.from({ length: rows }, (_, k) => from + k);

describe("idle fold (F8)", () => {
  it("folds committed rows into a stored group once the database is idle", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 3000);
    expect(residentRows(path, t)).toBe(3000);
    await until(() => residentRows(path, t) === 0);
    expect(await ids(path, t)).toEqual(range(0, 3000));
    // Writing continues into a new memtable, which folds again once idle.
    await insert(path, t, 3000, 2000);
    await until(() => residentRows(path, t) === 0);
    expect(await ids(path, t)).toEqual(range(0, 5000));
    await harness.space.audit();
    await harness.close();
  });

  it("folds rows recovery replayed from the log", async () => {
    const harness = new Harness("strict", "sim", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2500);
    // Crashed before the idle interval passed: the rows exist only in the log.
    const reopened = await harness.crash();
    expect(residentRows(reopened, t)).toBe(2500);
    await until(() => residentRows(reopened, t) === 0);
    expect(await ids(reopened, t)).toEqual(range(0, 2500));
    // And the folded group, not the log, is what the next open reads.
    const again = await harness.reopen();
    expect(residentRows(again, t)).toBe(0);
    expect(await ids(again, t)).toEqual(range(0, 2500));
    await harness.close();
  });

  it("waits for a stream of writes to stop", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    // Commits every 30 ms for 600 ms: never idle for a whole interval, so no fold starts.
    const end = performance.now() + 600;
    let next = 2000;
    while (performance.now() < end) {
      await insert(path, t, next, 4);
      next += 4;
      await pause(30);
    }
    expect(path.maintenance.idleFolds).toBe(0);
    await until(() => residentRows(path, t) === 0);
    expect(await ids(path, t)).toEqual(range(0, next));
    await harness.close();
  });

  it("folds only within the frozen headroom and never puts writers into backpressure", async () => {
    // Five qualifying tables, each memtable about 4 MiB of buffers (512 INT columns): freezing
    // them all at once is 20 MiB frozen, past the bound at which writers wait.
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1 });
    const path = await harness.open();
    const wide = Array.from({ length: 512 }, (_, k) => column(`c${String(k)}`, INT, k === 0));
    const tables: number[] = [];
    for (let k = 0; k < 5; k++) {
      let id = 0;
      await autocommit(path, async (s) => {
        id =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`w${String(k)}`, wide),
            })
          ).id ?? 0;
      });
      await autocommit(path, (s) =>
        s.table(id).insert(batch(...wide.map((_, c) => ints([c]))), null),
      );
      tables.push(id);
    }
    let worstFrozen = 0;
    let pressured = false;
    await until(() => {
      const stats = path.stats();
      worstFrozen = Math.max(worstFrozen, stats.frozenMemtables);
      pressured ||= stats.backpressure;
      return tables.every((id) => residentRows(path, id) === 0);
    });
    // About 4 MiB each against 8 MiB of headroom: two at a time, never five.
    expect(worstFrozen).toBeLessThanOrEqual(2);
    expect(pressured).toBe(false);
    expect(path.maintenance.idleFolds).toBe(5);
    await harness.close();
  });

  it("refolds rows a committed TRUNCATE replaced, and rows its rollback restored", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 500);
    // Commit: truncate, then 2,000 rows in the same transaction.
    const tx = await path.begin();
    const s = tx.statement({ rules });
    await s.changeCatalog({ kind: "truncateTable", tableId: t });
    await s.table(t).insert(batch(ints(range(1000, 2000)), ints(range(1000, 2000))), null);
    await s.end();
    await (
      await tx.commit(null)
    ).durable;
    await until(() => residentRows(path, t) === 0);
    expect(await ids(path, t)).toEqual(range(1000, 2000));
    // Rollback: a pending truncate hides 2,000 qualifying rows past the idle check.
    await insert(path, t, 5000, 2000);
    const pending = await path.begin();
    const st = pending.statement({ rules });
    await st.changeCatalog({ kind: "truncateTable", tableId: t });
    await st.end();
    await pause(SETTLE_MS);
    pending.rollback();
    await until(() => residentRows(path, t) === 0);
    expect(await ids(path, t)).toEqual([...range(1000, 2000), ...range(5000, 2000)]);
    await harness.close();
  });

  it("leaves a memtable under foldRows resident, so small writes make no tiny groups", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 1000);
    await pause(SETTLE_MS);
    expect(residentRows(path, t)).toBe(1000);
    expect(path.publications).toBe(0);
    await harness.close();
  });

  it("waits for a gap between readers, but runs beside a held one without changing it", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    const held = path.pin();
    const seen = await rowsOf(held, t);
    // Due 100 ms after the commit, but postponed while a reader is live …
    await pause(200);
    expect(path.maintenance.idleFolds).toBe(0);
    expect(residentRows(path, t)).toBe(2000);
    // … for at most FOLD_READER_WAIT_MS: a held reader cannot starve it.
    await until(() => residentRows(path, t) === 0);
    expect(path.maintenance.idleFolds).toBe(1);
    // The held reader's snapshot is the one it pinned: same rows, still from its memtable.
    expect(await rowsOf(held, t)).toEqual(seen);
    expect(
      held
        .table(t, { budget: FREE })
        .segments.filter((segment) => segment.kind !== "group")
        .reduce((sum, segment) => sum + segment.rowCount, 0),
    ).toBe(2000);
    held.release();
    await harness.space.audit();
    await harness.close();
  });

  it("a reader pinned before the fold publishes still reads its rows after it", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    // Hold the fold's publication, then pin a reader the fold did not see when it started.
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    const publish = harness.space.publish.bind(harness.space);
    harness.space.publish = async (root, options) => {
      entered();
      await gate;
      return publish(root, options);
    };
    await started;
    const reader = path.pin();
    resume();
    await until(() => residentRows(path, t) === 0);
    harness.space.publish = publish;
    expect((await rowsOf(reader, t)).map((row) => Number(row[0])).sort((a, b) => a - b)).toEqual(
      range(0, 2000),
    );
    reader.release();
    await harness.space.audit();
    await harness.close();
  });

  it("never holds up a writer: a commit during the fold finishes while the fold waits", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    const other = await table(path, "u");
    await insert(path, t, 0, 2000);
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    const publish = harness.space.publish.bind(harness.space);
    harness.space.publish = async (root, options) => {
      entered();
      await gate;
      return publish(root, options);
    };
    await started;
    // The fold is parked in its publication; writers to both tables commit meanwhile.
    await insert(path, t, 2000, 10);
    await insert(path, other, 0, 10);
    resume();
    harness.space.publish = publish;
    await path.quiesce();
    expect(await ids(path, t)).toEqual(range(0, 2010));
    expect(await ids(path, other)).toEqual(range(0, 10));
    await harness.close();
  });

  it("yields the event loop while it folds 50,000 rows", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    for (let from = 0; from < 50_000; from += 10_000) await insert(path, t, from, 10_000);
    expect(residentRows(path, t)).toBe(50_000);
    // A foreground task (a query's message) waits at most one slice, not the whole fold.
    let worst = 0;
    let last = performance.now();
    const ticker = setInterval(() => {
      const now = performance.now();
      worst = Math.max(worst, now - last);
      last = now;
    }, 1);
    const before = path.publications;
    const deadline = performance.now() + 10_000;
    while (path.publications === before && performance.now() < deadline) await pause(5);
    clearInterval(ticker);
    expect(residentRows(path, t)).toBe(0);
    expect(worst).toBeLessThan(50);
    await harness.close();
  });

  it("yields between columns while it folds a wide table", async () => {
    // Gaps are measured until the fold reaches its publication. Building the root re-encodes
    // the 768-column catalog record in one task (about 50 ms here), as every publication on main
    // does: a limit of root encoding, not of the fold's own work, which is what this pins.
    let publishing = false;
    const harness = new Harness("strict", "memory", undefined, undefined, {
      foldRows: 1024,
      beforeFlushPublish: () => {
        publishing = true;
        return Promise.resolve();
      },
    });
    const path = await harness.open();
    const wide = Array.from({ length: 768 }, (_, k) => column(`c${String(k)}`, INT, k === 0));
    let t = 0;
    await autocommit(path, async (s) => {
      t = (await s.changeCatalog({ kind: "createTable", table: tableInput("wide", wide) })).id ?? 0;
    });
    const rows = range(0, 1536);
    await autocommit(path, (s) =>
      s.table(t).insert(batch(...wide.map((_, c) => ints(rows.map((r) => r * 768 + c)))), null),
    );
    let worst = 0;
    let last = performance.now();
    const ticker = setInterval(() => {
      const now = performance.now();
      if (!publishing) worst = Math.max(worst, now - last);
      last = now;
    }, 1);
    await until(() => residentRows(path, t) === 0);
    clearInterval(ticker);
    expect(worst).toBeLessThan(50);
    await harness.close();
  });

  it("encodes a fold behind foreground work, through background-priority turns", async () => {
    let posted = 0;
    const foldHost: BackgroundHost = {
      setTimeout: (callback, ms) => setTimeout(callback, ms),
      now: () => performance.now(),
      postBackground: (callback) => {
        posted++;
        setImmediate(callback);
      },
    };
    const harness = new Harness("strict", "memory", undefined, undefined, {
      foldRows: 1024,
      foldHost,
    });
    const path = await harness.open();
    const t = await table(path);
    for (let from = 0; from < 50_000; from += 10_000) await insert(path, t, from, 10_000);
    // The writes themselves (no fold has frozen them) never take a background turn.
    expect(posted).toBe(0);
    await until(() => residentRows(path, t) === 0);
    expect(posted).toBeGreaterThan(0);
    expect(await ids(path, t)).toEqual(range(0, 50_000));
    await harness.close();
  });

  for (const [waiter, wait] of [
    [
      "quiesce",
      (path: WritePathImpl, harness: Harness) => path.quiesce().then(() => harness.close()),
    ],
    ["close", (_: WritePathImpl, harness: Harness) => harness.close()],
  ] as const)
    it(`${waiter} waiting on a fold finishes though background turns never come (escalation)`, async () => {
      // A foreground that never lets background tasks run, and no aging timer: only escalation
      // can resume the fold's pause the waiter finds pending.
      let posted = 0;
      const foldHost: BackgroundHost = {
        setTimeout: () => 0,
        now: () => performance.now(),
        postBackground: () => {
          posted++;
        },
      };
      const harness = new Harness("strict", "sim", undefined, undefined, {
        foldRows: 1024,
        foldHost,
      });
      const path = await harness.open();
      const t = await table(path);
      for (let from = 0; from < 50_000; from += 10_000) await insert(path, t, from, 10_000);
      await until(() => posted > 0);
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        wait(path, harness),
        new Promise((_, reject) => {
          timer = setTimeout(() => {
            reject(new Error(`${waiter} still waits on a starved fold`));
          }, 3000);
        }),
      ]).finally(() => clearTimeout(timer));
      expect(harness.governor.usedBytes).toBe(0);
      const reopened = await harness.open();
      expect(await ids(reopened, t)).toEqual(range(0, 50_000));
      await harness.close();
    });

  it("close before the fold publishes cancels it: nothing publishes, every row reopens", async () => {
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    const harness = new Harness("strict", "sim", undefined, undefined, {
      foldRows: 1024,
      beforeFlushPublish: async () => {
        entered();
        await gate;
      },
    });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    await started;
    const before = path.publications;
    const closing = harness.close();
    await pause(10);
    expect(path.closed).toBe(true);
    resume();
    await closing;
    expect(path.publications).toBe(before);
    expect(harness.governor.usedBytes).toBe(0);
    const reopened = await harness.open();
    expect(await ids(reopened, t)).toEqual(range(0, 2000));
    await harness.close();
  });

  it("a step-down mid-fold (quiesce, then close) frees every byte, and reopens with every row", async () => {
    // The fold's flush parks after writing its group, before it publishes.
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    let parked = false;
    const harness = new Harness("strict", "sim", undefined, undefined, {
      foldRows: 1024,
      beforeFlushPublish: async () => {
        if (parked) return;
        parked = true;
        entered();
        await gate;
      },
    });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    await started;
    expect(path.maintenance.idleFolds).toBe(1);
    const stepDown = path.quiesce().then(() => harness.close());
    await pause(20);
    resume();
    await stepDown;
    expect(harness.governor.usedBytes).toBe(0);
    const reopened = await harness.open();
    expect(await ids(reopened, t)).toEqual(range(0, 2000));
    await harness.close();
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("close before the fold starts cancels its timer and frees every byte", async () => {
    const harness = new Harness("strict", "sim", undefined, undefined, { foldRows: 1024 });
    const path = await harness.open();
    const t = await table(path);
    await insert(path, t, 0, 2000);
    await harness.close();
    expect(path.maintenance.idleFolds).toBe(0);
    expect(harness.governor.usedBytes).toBe(0);
    await pause(SETTLE_MS);
    const reopened = await harness.open();
    expect(await ids(reopened, t)).toEqual(range(0, 2000));
    await harness.close();
  });
});

describe("idle fold crash points (F8)", () => {
  const FOLD_ROWS = 8;
  /** Folded rows the last transaction deletes, one from each burst. */
  const DOOMED = [3, 14, 30];
  /**
   * Three bursts, each folded on idle (no quiesce, no memtable bound reached), then a delete of
   * folded rows committed with a fourth burst, so the last fold also folds deletions.
   */
  async function foldScenario(harness: Harness, outcome: Outcome): Promise<void> {
    const path = await harness.open();
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", INT)]),
          })
        ).id ?? 0;
    });
    for (let burst = 0; burst < 3; burst++) {
      const from = burst * 12;
      const keys = range(from, 12);
      for (const id of keys) outcome.uncertain.set(id, [id, "absent"]);
      // All or none, apart from the rows the last commit deletes (its replacement covers them).
      outcome.atomic?.push(keys.filter((id) => !DOOMED.includes(id)));
      await autocommit(path, (s) => s.table(t).insert(batch(ints(keys), ints(keys)), null));
      for (const id of keys) {
        outcome.uncertain.delete(id);
        outcome.acked.set(id, id);
      }
      // Idle: the fold runs on its own and publishes the burst as a group.
      await idle(path);
    }
    const doomed = DOOMED;
    const located = await probe(path, t, path.catalog.table(t)?.primaryKey ?? 0, doomed);
    const fourth = range(100, 12);
    for (const id of doomed) outcome.uncertain.set(id, [id, "deleted"]);
    for (const id of fourth) outcome.uncertain.set(id, [id, "absent"]);
    // One commit: the deletes and inserts land together or not at all.
    outcome.replacements?.push({ before: [...doomed], after: [...fourth] });
    const tx = await path.begin();
    const s = tx.statement({ rules });
    await s.table(t).delete(batch(locators(located, t)), null);
    await s.table(t).insert(batch(ints(fourth), ints(fourth)), null);
    await s.end();
    await (
      await tx.commit(null)
    ).durable;
    for (const id of doomed) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, "deleted");
    }
    for (const id of fourth) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, id);
    }
    await idle(path);
    await harness.close();
  }

  /** Until the fold publishes, or the write path fails (the disk lost power under it). */
  async function idle(path: WritePathImpl): Promise<void> {
    const before = path.publications;
    await until(() => path.publications !== before || path.failure !== null);
  }

  it("recovers the same rows from a crash at every step of the idle folds", async () => {
    await sweep(
      (disk?: SimDisk) => new Harness("strict", "sim", 1024, disk, { foldRows: FOLD_ROWS }),
      foldScenario,
    );
  }, 600_000);

  it("verifies a crash-free fold run", async () => {
    const harness = new Harness("strict", "sim", 1024, undefined, { foldRows: FOLD_ROWS });
    const outcome: Outcome = {
      acked: new Map(),
      uncertain: new Map(),
      atomic: [],
      replacements: [],
    };
    await foldScenario(harness, outcome);
    expect(harness.path.maintenance.idleFolds).toBe(4);
    await verify(
      new Harness("strict", "sim", 1024, harness.disk, { foldRows: FOLD_ROWS }),
      outcome,
    );
  });
});
