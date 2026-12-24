/**
 * A spilling GROUP BY under a small cap (PR #81's review, A-1). Each memtable read made an
 * `AbortSignal.any` of the statement's signal (write/memory-read.ts), and the size job reads one
 * hint per interval: about 400,000 composites on one long-lived signal. Node links each as a
 * dependant of its sources and drops it through a FinalizationRegistry callback that walks all of a
 * source's dependants per collected one, as a task of its own: quadratic, 2-6 s per task.
 *
 * Laws: ruling R23 (long work yields to the owner's other tasks within about a slice; next/README
 * pipeline section) and next/signals.ts: a read's cancellation is linked for that read and removed
 * when it ends, so a statement's signal keeps nothing per finished read.
 */
import { expect, it, onTestFinished } from "vitest";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

/** Rows, each its own group; the aggregate spills under the 44 MiB cap below. (At 24 MiB a table
 * this small plans 34.5 MB of fixed buffers, above the cap.) At 100,000 rows the case took up to
 * 147 s on CI's coverage shard; at 30,000 it takes about a fifth as long. */
const ROWS = 30_000;
/** Far above what this query's own work takes between task yields (about 20 ms here, the rest
 * V8's collector), and far below the composites' cleanup (4.4 s per task on main at 100,000
 * rows). At this test's rows a composite per read (90,040 of them) is rejected by the count
 * below; its cleanup's longest task is then about 0.1 s. */
const LONGEST_TASK_MS = 1000;
/** Signals composed per statement at most, never per read or step: its write credits' growth
 * signal (only once a growth waits) and its read step's, each one shared composite for the
 * statement's whole life (next/signals.ts `sharedSignal`; #84 r2 moved these off per-call
 * listener links), and the engine-owned signal that follows the caller's (`ownedSignal`, #84 r3:
 * no engine listener on a caller's signal). Per-site recurrence is checked separately
 * (testing/stopped-caller-signals.test.ts, "one caller's 128 credit growths … compose at most
 * once"). */
const PER_STATEMENT = 3;
/** A native statement with a trigger body composes a few per statement (its command root, its
 * registries, its session: 9 here), never per row. */
const STATEMENT_COMPOSITES = 16;

/**
 * Counts `AbortSignal.any` calls until `stop`. Each case owns its patch: `stop` is idempotent,
 * also runs when the case ends (a timed-out case's body may still run after it), and never undoes
 * a later case's patch.
 */
function countComposites(): { count(): number; stop(): void } {
  const any = AbortSignal.any.bind(AbortSignal);
  let count = 0;
  const counting = (signals: AbortSignal[]) => {
    count++;
    return any(signals);
  };
  AbortSignal.any = counting;
  const stop = () => {
    if (AbortSignal.any === counting) AbortSignal.any = any;
  };
  onTestFinished(stop);
  return { count: () => count, stop };
}

it("a spilling GROUP BY under a small cap composes no signal per read and runs no multi-second task", async () => {
  const core = new StorageCore();
  (core.harness as { governor: Governor }).governor = new Governor(44 << 20);
  await core.open();
  try {
    await core.execute("CREATE TABLE t (id int PRIMARY KEY, a int, g int, s text)");
    await core.execute(
      `INSERT INTO t SELECT i, CAST((CAST(i AS bigint) * 7919) % 1000003 AS int), i % 1000, repeat('v', 256) || (i % 977) FROM generate_series(1, ${String(ROWS)}) AS i`,
    );
    let spillFiles = 0;
    const create = core.spill.create.bind(core.spill);
    core.spill.create = (queryId: number) => {
      spillFiles++;
      return create(queryId);
    };
    const composites = countComposites();
    // The longest task: the longest gap between turns of an immediate chain.
    let last = performance.now(),
      longest = 0,
      ticking = true;
    const tick = () => {
      const now = performance.now();
      longest = Math.max(longest, now - last);
      last = now;
      if (ticking) setImmediate(tick);
    };
    setImmediate(tick);
    const { execution, release } = core.start(
      // Four copies of the text for each group, about 34 MB: one copy of it fits under the cap.
      core.prepare(
        "SELECT a, count(*) AS n, max(s) AS m, max(s || 'a') AS ma, max(s || 'b') AS mb, max(s || 'c') AS mc FROM t GROUP BY a",
      ),
    );
    let rows = 0;
    try {
      for (;;) {
        const frame = await execution.results.next();
        if (frame === null) break;
        rows += frame.payload.rowCount;
        frame.release();
      }
      await execution.delivered;
    } finally {
      release();
      ticking = false;
      longest = Math.max(longest, performance.now() - last);
    }
    composites.stop();
    // a = i * 7919 mod a prime above ROWS: every row its own group.
    expect(rows).toBe(ROWS);
    expect(spillFiles, "the aggregate spilled").toBeGreaterThan(0);
    expect
      .soft(composites.count(), "AbortSignal.any calls while the query ran")
      .toBeLessThanOrEqual(PER_STATEMENT);
    expect.soft(longest, "the longest task while the query ran (ms)").toBeLessThan(LONGEST_TASK_MS);
  } finally {
    await core.close();
  }
}, 180_000);

/**
 * Writes over an index: their steps' memory waits (write/credits.ts growTo, transaction.ts
 * memoryWait), the page reads of a read step (exec/read-step.ts) and the memtable reads of their
 * row completion each composed a signal on the statement's (155 on main for this history).
 */
it("inserts, updates and deletes over an index compose no signal per step or read", async () => {
  const core = new StorageCore();
  (core.harness as { governor: Governor }).governor = new Governor(64 << 20);
  await core.open();
  try {
    await core.execute("CREATE TABLE t (id int PRIMARY KEY, a int, s text)");
    await core.execute("CREATE INDEX t_a ON t (a)");
    const composites = countComposites();
    let statements = 2;
    for (let from = 1; from <= 200_000; from += 20_000, statements++)
      await core.execute(
        `INSERT INTO t SELECT i, i % 1000, 'v' || (i % 977) FROM generate_series(${String(from)}, ${String(from + 19_999)}) AS i`,
      );
    await core.execute("UPDATE t SET s = 'y' WHERE id % 3 = 0");
    await core.execute("DELETE FROM t WHERE id % 5 = 0");
    composites.stop();
    expect(composites.count(), "AbortSignal.any calls while the writes ran").toBeLessThanOrEqual(
      PER_STATEMENT * statements,
    );
  } finally {
    await core.close();
  }
}, 300_000);

/**
 * Single-row INSERTs, each its own statement, whose write credits grow at once. Each composed its
 * growth signal up front (write/credits.ts `#growTo`): one composite per statement, made before
 * anything waited (200 for 200 INSERTs), which made single-row INSERTs 5-9% slower than before
 * #84. A growth composes it only when it waits.
 */
it("single-row INSERTs whose memory is served at once compose no signal per statement", async () => {
  const core = new StorageCore();
  await core.open();
  try {
    await core.execute("CREATE TABLE t (id int PRIMARY KEY, a int)");
    const composites = countComposites();
    for (let id = 1; id <= 200; id++) await core.execute(`INSERT INTO t VALUES (${String(id)}, 1)`);
    composites.stop();
    expect(composites.count(), "AbortSignal.any calls while the INSERTs ran").toBeLessThanOrEqual(
      PER_STATEMENT,
    );
  } finally {
    await core.close();
  }
});

/**
 * Through the native owner: an UPDATE whose AFTER trigger inserts a row per updated row, under a
 * foreign key. Each row's native steps, root funding, row bindings, checks and follows composed a
 * signal on the statement's scope (84,041 for these 2,000 rows on main, quadratic to clean up:
 * the UPDATE took 9 s). Composites must not grow with the rows.
 */
it("a trigger UPDATE through the native owner composes no signal per row", async () => {
  const owner = await publicOwner({ capBytes: 64 << 20 }),
    db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    await db.execute("CREATE TABLE p (id int PRIMARY KEY, v int)");
    await db.execute("CREATE TABLE c (id int PRIMARY KEY, p int REFERENCES p(id), v int)");
    await db.execute("CREATE TABLE audit (id int, v int)");
    await db.execute(
      "CREATE TRIGGER t_up AFTER UPDATE ON p BEGIN INSERT INTO audit VALUES (NEW.id, NEW.v); END",
    );
    await db.execute("INSERT INTO p SELECT i, i FROM generate_series(1, 2000) AS i");
    await db.execute("INSERT INTO c SELECT i, i, i FROM generate_series(1, 2000) AS i");
    const composites = countComposites();
    await db.execute("UPDATE p SET v = v + 1");
    composites.stop();
    expect(composites.count(), "AbortSignal.any calls while the UPDATE ran").toBeLessThanOrEqual(
      STATEMENT_COMPOSITES,
    );
    const audit = await db.query<{ n: number }>("SELECT count(*) AS n FROM audit");
    expect(Number(audit.rows()[0]?.n)).toBe(2000);
  } finally {
    await owner.close();
  }
}, 300_000);

/**
 * A parent key update: an indexed `ON UPDATE CASCADE` and an informational (NOT ENFORCED) key.
 * Each changed parent row's capture composed two signals (#84 review: 265 for 128 parents, 73 for
 * 32; the non-key UPDATE above never reaches the capture). Composites must not grow with rows.
 */
it.each([
  ["ON UPDATE CASCADE", 128],
  ["NOT ENFORCED", 32],
] as const)(
  "a parent key update (%s) composes no signal per changed parent",
  async (rule, n) => {
    const owner = await publicOwner({ capBytes: 64 << 20 }),
      db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      await db.execute("CREATE TABLE p (id int PRIMARY KEY)");
      await db.execute(`CREATE TABLE c (id int PRIMARY KEY, pid int REFERENCES p(id) ${rule})`);
      await db.execute(`INSERT INTO p SELECT i FROM generate_series(1, ${String(n)}) AS i`);
      await db.execute(`INSERT INTO c SELECT i, i FROM generate_series(1, ${String(n)}) AS i`);
      const composites = countComposites();
      await db.execute("UPDATE p SET id = id + 1000");
      composites.stop();
      expect(composites.count(), "AbortSignal.any calls while the UPDATE ran").toBeLessThanOrEqual(
        STATEMENT_COMPOSITES,
      );
      const moved = await db.query<{ n: number }>("SELECT count(*) AS n FROM c WHERE pid > 1000");
      expect(Number(moved.rows()[0]?.n), "the children follow their parents").toBe(n);
    } finally {
      await owner.close();
    }
    expect(owner.core.harness.governor.usedBytes).toBe(0);
  },
  300_000,
);
